use std::collections::HashSet;

use async_graphql::{
    Variables,
    parser::{
        parse_query,
        types::{DocumentOperations, OperationType},
    },
};
use axum::{
    Router,
    extract::{DefaultBodyLimit, State},
    http::{HeaderValue, StatusCode, header},
    middleware,
    response::Response,
    routing::{get, post},
};
use diesel::{
    OptionalExtension, QueryableByName, sql_query,
    sql_types::{BigInt, Integer, Nullable, Text},
};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde::{Deserialize, Serialize};
use svod_kernel::{
    AppState,
    domain::access::AuthUser,
    error::{ApiResult, AppError, ErrorBody},
    extract::{Json, Path, Query},
    migrations::Migration,
    session::CurrentUser,
    storage::{PgPool, Storage, internal},
};
use utoipa::{IntoParams, OpenApi, ToSchema};

use super::{GraphqlRequest, GraphqlResponse};

pub(super) const MIGRATIONS: &[Migration] = &[Migration::new(
    "2026-12-26-000000_graphql_saved_queries",
    "CREATE TABLE graphql_saved_queries (
        owner_id text NOT NULL,
        name text COLLATE \"C\" NOT NULL,
        query_text text NOT NULL,
        operation_name text,
        variables text,
        cache_seconds integer CHECK (cache_seconds BETWEEN 0 AND 300),
        revision text NOT NULL DEFAULT gen_random_uuid()::text,
        PRIMARY KEY (owner_id, name)
    )",
)];

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/graphql/saved", get(list))
        .route("/graphql/saved/{name}", get(read).put(put).delete(delete))
        .route("/graphql/saved/{name}/execute", post(execute))
        .layer(DefaultBodyLimit::max(super::MAX_BODY_BYTES))
        .layer(middleware::map_response(no_store))
}

async fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

#[derive(OpenApi)]
#[openapi(
    paths(put, read, list, delete, execute),
    components(schemas(SavedGraphqlPut, SavedGraphqlDefinition, SavedGraphqlExecution))
)]
pub(super) struct Api;

#[derive(Deserialize, ToSchema)]
struct SavedGraphqlPut {
    #[serde(flatten)]
    request: GraphqlRequest,
    /// Omit to create. To replace, send the revision from the current definition.
    revision: Option<String>,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct SavedGraphqlExecution {
    /// Overrides saved variables by name. An explicit null overrides a saved value.
    #[schema(value_type = Option<std::collections::BTreeMap<String, serde_json::Value>>)]
    variables: Option<Variables>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct SavedGraphqlDefinition {
    name: String,
    query: String,
    #[schema(nullable = false)]
    #[serde(skip_serializing_if = "Option::is_none")]
    operation_name: Option<String>,
    #[schema(value_type = Option<std::collections::BTreeMap<String, serde_json::Value>>, nullable = false)]
    #[serde(skip_serializing_if = "Option::is_none")]
    variables: Option<Variables>,
    #[schema(nullable = false, maximum = 300)]
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_seconds: Option<u32>,
    revision: String,
}

impl SavedGraphqlDefinition {
    fn into_request(
        self,
        overrides: Option<Variables>,
    ) -> ApiResult<(GraphqlRequest, Vec<String>)> {
        let variables = match (self.variables, overrides) {
            (Some(mut saved), Some(mut overrides)) => {
                saved.append(&mut overrides);
                Some(saved)
            }
            (saved, overrides) => saved.or(overrides),
        };
        let request = GraphqlRequest {
            query: self.query,
            operation_name: self.operation_name,
            variables,
            cache_seconds: self.cache_seconds,
        };
        if serde_json::to_vec(&request).map_err(internal)?.len() > super::MAX_BODY_BYTES {
            return Err(AppError::BadRequest(
                "Query with parameters exceeds 64 KiB".into(),
            ));
        }
        let variables = validate(&request)?;
        Ok((request, variables))
    }
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct ListParams {
    /// Return names strictly after this name, in ascending order.
    after: Option<String>,
    /// Number of definitions to return (default: 20).
    #[param(minimum = 1, maximum = 50)]
    limit: Option<i64>,
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct DeleteParams {
    /// Revision from the current definition.
    revision: String,
}

fn owner(user: &AuthUser) -> ApiResult<&str> {
    if user.is_guest() || user.uid().is_empty() {
        return Err(AppError::Unauthorized);
    }
    Ok(user.uid())
}

fn pool(state: &AppState) -> ApiResult<PgPool> {
    state
        .get::<Storage>()
        .as_deref()
        .and_then(Storage::pool)
        .cloned()
        .ok_or_else(|| AppError::NotConfigured("PostgreSQL is required for saved queries".into()))
}

fn check_name(name: &str) -> ApiResult<()> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return Err(AppError::BadRequest(
            "Query name must contain 1 to 64 Latin letters, digits, hyphens, or underscores".into(),
        ));
    }
    Ok(())
}

fn validate(request: &GraphqlRequest) -> ApiResult<Vec<String>> {
    if request.cache_seconds.is_some_and(|seconds| seconds > 300) {
        return Err(AppError::BadRequest(
            "cacheSeconds: 0 to 300 seconds".into(),
        ));
    }
    if request.query.contains('\0') {
        return Err(AppError::BadRequest(
            "Query contains a null character".into(),
        ));
    }
    let document = parse_query(&request.query).map_err(|error| {
        AppError::BadRequestWithDetails("GraphQL syntax error".into(), vec![error.to_string()])
    })?;
    let operation = match (&document.operations, request.operation_name.as_deref()) {
        (DocumentOperations::Single(operation), None) => Some(operation),
        (DocumentOperations::Multiple(operations), Some(name)) => operations.get(name),
        (DocumentOperations::Multiple(operations), None) if operations.len() == 1 => {
            operations.values().next()
        }
        _ => None,
    }
    .ok_or_else(|| {
        AppError::BadRequest("Specify the name of an existing GraphQL operation".into())
    })?;
    if operation.node.ty != OperationType::Query {
        return Err(AppError::BadRequest(
            "Only a query operation can be saved".into(),
        ));
    }
    let definitions = &operation.node.variable_definitions;
    let declared: HashSet<_> = definitions
        .iter()
        .map(|def| def.node.name.node.as_str())
        .collect();
    if declared.len() != definitions.len() {
        return Err(AppError::BadRequest(
            "Operation declares a variable more than once".into(),
        ));
    }
    if let Some(variables) = &request.variables
        && let Some(name) = variables
            .keys()
            .find(|name| !declared.contains(name.as_str()))
    {
        return Err(AppError::BadRequest(format!(
            "Operation does not declare variable ${name}"
        )));
    }
    Ok(definitions
        .iter()
        .map(|definition| definition.node.name.node.to_string())
        .collect())
}

#[derive(QueryableByName)]
struct SavedRow {
    #[diesel(sql_type = Text)]
    name: String,
    #[diesel(sql_type = Text)]
    query_text: String,
    #[diesel(sql_type = Nullable<Text>)]
    operation_name: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    variables: Option<String>,
    #[diesel(sql_type = Nullable<Integer>)]
    cache_seconds: Option<i32>,
    #[diesel(sql_type = Text)]
    revision: String,
}

impl TryFrom<SavedRow> for SavedGraphqlDefinition {
    type Error = AppError;

    fn try_from(row: SavedRow) -> ApiResult<Self> {
        Ok(Self {
            name: row.name,
            query: row.query_text,
            operation_name: row.operation_name,
            variables: row
                .variables
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(internal)?,
            cache_seconds: row
                .cache_seconds
                .map(u32::try_from)
                .transpose()
                .map_err(internal)?,
            revision: row.revision,
        })
    }
}

#[derive(QueryableByName)]
struct Revision {
    #[diesel(sql_type = Text)]
    revision: String,
}

fn conflict() -> AppError {
    AppError::Conflict("Name is taken or saved query revision is outdated".into())
}

async fn save(
    db: &mut AsyncPgConnection,
    owner: &str,
    name: String,
    input: SavedGraphqlPut,
) -> ApiResult<SavedGraphqlDefinition> {
    let GraphqlRequest {
        query,
        operation_name,
        variables,
        cache_seconds,
    } = input.request;
    let data = variables
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(internal)?;
    let seconds = cache_seconds
        .map(i32::try_from)
        .transpose()
        .map_err(internal)?;
    let expected = input.revision.as_deref();
    let statement = if expected.is_some() {
        sql_query(
            "UPDATE graphql_saved_queries SET query_text=$3, operation_name=$4, variables=$5,
                   cache_seconds=$6, revision=DEFAULT WHERE owner_id=$1 AND name=$2 AND revision=$7
                   RETURNING revision",
        )
    } else {
        sql_query("INSERT INTO graphql_saved_queries (owner_id,name,query_text,operation_name,variables,cache_seconds)
                   VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (owner_id,name) DO NOTHING RETURNING revision")
    };
    let statement = statement
        .bind::<Text, _>(owner)
        .bind::<Text, _>(&name)
        .bind::<Text, _>(&query)
        .bind::<Nullable<Text>, _>(operation_name.as_deref())
        .bind::<Nullable<Text>, _>(data.as_deref())
        .bind::<Nullable<Integer>, _>(seconds);
    let result: Option<Revision> = match expected {
        Some(value) => statement.bind::<Text, _>(value).get_result(db).await,
        None => statement.get_result(db).await,
    }
    .optional()
    .map_err(internal)?;
    let revision = result.ok_or_else(conflict)?.revision;
    Ok(SavedGraphqlDefinition {
        name,
        query,
        operation_name,
        variables,
        cache_seconds,
        revision,
    })
}

async fn load(
    db: &mut AsyncPgConnection,
    owner: &str,
    name: &str,
) -> ApiResult<SavedGraphqlDefinition> {
    sql_query(
        "SELECT name,query_text,operation_name,variables,cache_seconds,revision
               FROM graphql_saved_queries WHERE owner_id=$1 AND name=$2",
    )
    .bind::<Text, _>(owner)
    .bind::<Text, _>(name)
    .get_result::<SavedRow>(db)
    .await
    .optional()
    .map_err(internal)?
    .ok_or(AppError::NotFound)?
    .try_into()
}

async fn remove(
    db: &mut AsyncPgConnection,
    owner: &str,
    name: &str,
    revision: &str,
) -> ApiResult<()> {
    let deleted = sql_query(
        "DELETE FROM graphql_saved_queries WHERE owner_id=$1 AND name=$2 AND revision=$3",
    )
    .bind::<Text, _>(owner)
    .bind::<Text, _>(name)
    .bind::<Text, _>(revision)
    .execute(db)
    .await
    .map_err(internal)?;
    if deleted == 0 {
        return Err(conflict());
    }
    Ok(())
}

#[utoipa::path(put, path = "/api/v1/graphql/saved/{name}", tag = "GraphQL", operation_id = "putSavedGraphqlQuery",
    params(("name" = String, Path, description = "Query name: 1–64 ASCII letters, digits, hyphens or underscores")),
    request_body = SavedGraphqlPut,
    responses(
        (status = 200, description = "Definition replaced", body = SavedGraphqlDefinition),
        (status = 201, description = "Definition created", body = SavedGraphqlDefinition),
        (status = 400, description = "Invalid definition or name", body = ErrorBody),
        (status = 401, description = "Sign-in required", body = ErrorBody),
        (status = 409, description = "Name exists or revision no longer matches", body = ErrorBody),
        (status = 500, description = "Storage error", body = ErrorBody),
        (status = 503, description = "PostgreSQL is not configured", body = ErrorBody)
    )
)]
async fn put(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(name): Path<String>,
    Json(input): Json<SavedGraphqlPut>,
) -> ApiResult<(StatusCode, Json<SavedGraphqlDefinition>)> {
    let owner = owner(&user)?;
    check_name(&name)?;
    validate(&input.request)?;
    let status = if input.revision.is_some() {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    let mut db = pool(&state)?.get().await.map_err(internal)?;
    Ok((status, Json(save(&mut db, owner, name, input).await?)))
}

async fn get_definition(
    state: &AppState,
    user: &AuthUser,
    name: &str,
) -> ApiResult<SavedGraphqlDefinition> {
    let owner = owner(user)?;
    check_name(name)?;
    let mut db = pool(state)?.get().await.map_err(internal)?;
    load(&mut db, owner, name).await
}

pub(super) async fn template(
    state: &AppState,
    user: &AuthUser,
    name: &str,
) -> ApiResult<serde_json::Value> {
    let (request, names) = get_definition(state, user, name)
        .await?
        .into_request(None)?;
    let mut template = serde_json::json!({"query": request.query, "variableNames": names});
    if let Some(operation) = request.operation_name {
        template["operationName"] = serde_json::Value::String(operation);
    }
    if let Some(variables) = request.variables {
        template["variables"] = serde_json::to_value(variables).map_err(internal)?;
    }
    Ok(template)
}

#[utoipa::path(get, path = "/api/v1/graphql/saved/{name}", tag = "GraphQL", operation_id = "getSavedGraphqlQuery",
    params(("name" = String, Path, description = "Query name")),
    responses(
        (status = 200, description = "Saved definition", body = SavedGraphqlDefinition),
        (status = 400, description = "Invalid name", body = ErrorBody),
        (status = 401, description = "Sign-in required", body = ErrorBody),
        (status = 404, description = "No such query for the current user", body = ErrorBody),
        (status = 500, description = "Storage error", body = ErrorBody),
        (status = 503, description = "PostgreSQL is not configured", body = ErrorBody)
    )
)]
async fn read(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(name): Path<String>,
) -> ApiResult<Json<SavedGraphqlDefinition>> {
    get_definition(&state, &user, &name).await.map(Json)
}

#[utoipa::path(get, path = "/api/v1/graphql/saved", tag = "GraphQL", operation_id = "listSavedGraphqlQueries",
    params(ListParams),
    responses(
        (status = 200, description = "Definitions of the current user, ordered by name. Pass the last name as after for the next page.", body = [SavedGraphqlDefinition]),
        (status = 400, description = "Invalid pagination parameters", body = ErrorBody),
        (status = 401, description = "Sign-in required", body = ErrorBody),
        (status = 500, description = "Storage error", body = ErrorBody),
        (status = 503, description = "PostgreSQL is not configured", body = ErrorBody)
    )
)]
async fn list(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Query(params): Query<ListParams>,
) -> ApiResult<Json<Vec<SavedGraphqlDefinition>>> {
    let owner = owner(&user)?;
    let after = match params.after.as_deref() {
        Some(name) => {
            check_name(name)?;
            name
        }
        None => "",
    };
    let limit = params.limit.unwrap_or(20);
    if !(1..=50).contains(&limit) {
        return Err(AppError::BadRequest("limit: 1 to 50".into()));
    }
    let mut db = pool(&state)?.get().await.map_err(internal)?;
    let rows = sql_query("SELECT name,query_text,operation_name,variables,cache_seconds,revision
                          FROM graphql_saved_queries WHERE owner_id=$1 AND name>$2 ORDER BY name LIMIT $3")
        .bind::<Text, _>(owner).bind::<Text, _>(after).bind::<BigInt, _>(limit)
        .load::<SavedRow>(&mut *db).await.map_err(internal)?;
    rows.into_iter()
        .map(TryInto::try_into)
        .collect::<ApiResult<_>>()
        .map(Json)
}

#[utoipa::path(delete, path = "/api/v1/graphql/saved/{name}", tag = "GraphQL", operation_id = "deleteSavedGraphqlQuery",
    params(("name" = String, Path, description = "Query name"), DeleteParams),
    responses(
        (status = 204, description = "Definition deleted"),
        (status = 400, description = "Invalid name or missing revision", body = ErrorBody),
        (status = 401, description = "Sign-in required", body = ErrorBody),
        (status = 409, description = "Revision no longer matches or definition is absent", body = ErrorBody),
        (status = 500, description = "Storage error", body = ErrorBody),
        (status = 503, description = "PostgreSQL is not configured", body = ErrorBody)
    )
)]
async fn delete(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(name): Path<String>,
    Query(params): Query<DeleteParams>,
) -> ApiResult<StatusCode> {
    let owner = owner(&user)?;
    check_name(&name)?;
    let mut db = pool(&state)?.get().await.map_err(internal)?;
    remove(&mut db, owner, &name, &params.revision).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(post, path = "/api/v1/graphql/saved/{name}/execute", tag = "GraphQL", operation_id = "executeSavedGraphqlQuery",
    params(("name" = String, Path, description = "Query name")),
    request_body = SavedGraphqlExecution,
    responses(
        (status = 200, description = "GraphQL data and/or errors from execution against the current schema and permissions", body = GraphqlResponse, headers(("Cache-Control" = String))),
        (status = 400, description = "Invalid name, request body or undeclared variable", body = ErrorBody),
        (status = 401, description = "Sign-in required", body = ErrorBody),
        (status = 404, description = "No such query for the current user", body = ErrorBody),
        (status = 409, description = "Registry changed during cache lookup", body = ErrorBody),
        (status = 500, description = "Storage or GraphQL schema error", body = ErrorBody),
        (status = 503, description = "PostgreSQL is not configured", body = ErrorBody)
    )
)]
async fn execute(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(name): Path<String>,
    Json(input): Json<SavedGraphqlExecution>,
) -> ApiResult<Json<serde_json::Value>> {
    let (request, _) = get_definition(&state, &user, &name)
        .await?
        .into_request(input.variables)?;
    super::run(state, user, request, 0).await.map(Json)
}

#[cfg(test)]
mod tests {
    use diesel_async::{AsyncConnection, SimpleAsyncConnection};
    use serde_json::json;

    use super::*;

    #[test]
    fn save_accepts_a_selected_query_and_rejects_malformed_or_ambiguous_documents()
    -> anyhow::Result<()> {
        let query = "query Data($id: ID!) { row(id:$id) } query Other { revision }";
        for (body, valid) in [
            (json!({"query":query,"operationName":"Data"}), true),
            (json!({"query":query,"operationName":"Absent"}), false),
            (json!({"query":query}), false),
            (
                json!({"query":query,"operationName":"Other","variables":{"id":"a"}}),
                false,
            ),
            (
                json!({"query":"{ revision }","operationName":"Data"}),
                false,
            ),
            (json!({"query":"query Data { revision }"}), true),
            (json!({"query":"mutation Modify { something }"}), false),
            (json!({"query":"query {"}), false),
        ] {
            let input: SavedGraphqlPut = serde_json::from_value(body.clone())?;
            assert_eq!(validate(&input.request).is_ok(), valid, "{body}");
        }
        Ok(())
    }

    #[test]
    fn execution_overrides_only_supplied_variables_including_explicit_null() -> anyhow::Result<()> {
        let definition = SavedGraphqlDefinition {
            name: "example".into(),
            query: "query Lookup($a: Int = 3, $b: Int, $c: Int = 4) { items(a:$a,b:$b,c:$c) }"
                .into(),
            operation_name: Some("Lookup".into()),
            variables: Some(serde_json::from_value(json!({"a":1,"b":2}))?),
            cache_seconds: None,
            revision: "revision".into(),
        };
        let overrides: SavedGraphqlExecution =
            serde_json::from_value(json!({"variables":{"a":null}}))?;
        let (request, names) = definition.into_request(overrides.variables)?;
        assert_eq!(names, ["a", "b", "c"]);
        assert_eq!(
            serde_json::to_value(request.variables)?,
            json!({"a":null,"b":2})
        );
        assert_eq!(request.operation_name.as_deref(), Some("Lookup"));
        assert_eq!(request.cache_seconds, None);
        assert!(serde_json::from_value::<SavedGraphqlExecution>(json!({"variables":[1]})).is_err());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires SVOD_TEST_DATABASE_URL (isolated temporary table)"]
    async fn owners_are_isolated_and_stale_cas_fails_even_after_recreation()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut db =
            AsyncPgConnection::establish(&std::env::var("SVOD_TEST_DATABASE_URL")?).await?;
        for migration in MIGRATIONS {
            db.batch_execute(
                &migration
                    .sql
                    .replacen("CREATE TABLE", "CREATE TEMP TABLE", 1),
            )
            .await?;
        }
        let name = "example";
        let body = |query: &str, revision: Option<&str>| {
            serde_json::from_value(json!({"query":query,"revision":revision}))
        };
        let a = save(&mut db, "a", name.into(), body("{ revision }", None)?).await?;
        assert!(matches!(
            load(&mut db, "b", name).await,
            Err(AppError::NotFound)
        ));
        assert!(matches!(
            remove(&mut db, "b", name, &a.revision).await,
            Err(AppError::Conflict(_))
        ));
        let b = save(&mut db, "b", name.into(), body("{ __typename }", None)?).await?;
        assert!(matches!(
            save(&mut db, "a", name.into(), body("{ __typename }", None)?).await,
            Err(AppError::Conflict(_))
        ));
        let updated = save(
            &mut db,
            "a",
            name.into(),
            body("{ alias: revision }", Some(&a.revision))?,
        )
        .await?;
        assert!(matches!(
            save(
                &mut db,
                "a",
                name.into(),
                body("{ __typename }", Some(&a.revision))?
            )
            .await,
            Err(AppError::Conflict(_))
        ));
        assert_eq!(load(&mut db, "a", name).await?.query, "{ alias: revision }");
        assert_eq!(load(&mut db, "b", name).await?.revision, b.revision);
        remove(&mut db, "a", name, &updated.revision).await?;
        let defaults = json!({"a":null,"b":"a\u{0}b"});
        let input = serde_json::from_value(json!({
            "query":"query Example($a:Int, $b:String) { lookup(a:$a,b:$b) }",
            "operationName":"Example",
            "variables":defaults,
            "cacheSeconds":30
        }))?;
        let recreated = save(&mut db, "a", name.into(), input).await?;
        assert!(matches!(
            remove(&mut db, "a", name, &updated.revision).await,
            Err(AppError::Conflict(_))
        ));
        let actual = load(&mut db, "a", name).await?;
        assert_eq!(actual.revision, recreated.revision);
        assert_eq!(actual.operation_name.as_deref(), Some("Example"));
        assert_eq!(serde_json::to_value(actual.variables)?, defaults);
        assert_eq!(actual.cache_seconds, Some(30));
        Ok(())
    }
}
