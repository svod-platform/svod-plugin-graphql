use std::{collections::BTreeMap, sync::Arc};

use async_graphql::{
    Error, ErrorExtensions, Request, Value, Variables,
    dynamic::{
        Field, FieldFuture, FieldValue, InputValue, Object, ResolverContext, Schema, SchemaError,
        TypeRef,
    },
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::header,
    response::IntoResponse,
    routing::post,
};
use serde::Deserialize;
use serde_json::Value as JsonValue;
use svod_kernel::{
    AppState,
    domain::access::AuthUser,
    error::{ApiResult, AppError},
    platform::Port,
    plugin::{Plugin, PluginDep, PluginManifest},
    session::CurrentUser,
};
use svod_plugin_host::{Connection, Query, Registry, Scalar};
use svod_plugin_rbac::authorize;
use utoipa::{OpenApi, ToSchema};

const MAX_BODY_BYTES: usize = 64 * 1024;
const MAX_DEPTH: usize = 16;
const MAX_COMPLEXITY: usize = 512;
const QUERY_ACTION: &str = "queries.execute";

pub struct GraphqlPlugin;

impl Plugin for GraphqlPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "graphql",
            name: "GraphQL",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "^0.4.0",
            deps: &[
                PluginDep {
                    id: "plugin-host",
                    version: "^0.1.0",
                },
                PluginDep {
                    id: "rbac",
                    version: "^0.1.0",
                },
            ],
            default_enabled: true,
            requires: &[Registry::NAME],
            provides: &[],
            features: &["graphql"],
        }
    }

    fn routes(&self) -> Router<AppState> {
        Router::new().route(
            "/graphql",
            post(execute).layer(DefaultBodyLimit::max(MAX_BODY_BYTES)),
        )
    }

    fn openapi(&self) -> Option<utoipa::openapi::OpenApi> {
        Some(Api::openapi())
    }
}

#[derive(OpenApi)]
#[openapi(paths(execute), components(schemas(GraphqlRequest)))]
struct Api;

#[derive(Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct GraphqlRequest {
    query: String,
    operation_name: Option<String>,
    #[schema(value_type = Option<BTreeMap<String, serde_json::Value>>)]
    variables: Option<Variables>,
}

struct Caller {
    state: AppState,
    user: AuthUser,
}

#[utoipa::path(post, path = "/api/v1/graphql", tag = "GraphQL",
    request_body = GraphqlRequest,
    responses(
        (status = 200, description = "GraphQL data and/or errors. Use introspection to discover permitted queries.", body = serde_json::Value),
        (status = 400, description = "Malformed JSON"),
        (status = 401, description = "Sign-in required"),
        (status = 413, description = "Request body exceeds 64 KiB"),
        (status = 415, description = "Expected a JSON request"),
        (status = 422, description = "Invalid GraphQL request envelope"),
        (status = 500, description = "Cannot build the GraphQL schema")
    )
)]
async fn execute(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Json(body): Json<GraphqlRequest>,
) -> ApiResult<impl IntoResponse> {
    if user.is_guest() || user.uid().is_empty() {
        return Err(AppError::Unauthorized);
    }
    let snapshot = state.require::<Registry>().snapshot();
    let mut visible = Vec::new();
    for connection in snapshot
        .connections
        .values()
        .filter(|c| !c.queries.is_empty())
    {
        match authorize(&state, &user, QUERY_ACTION, &connection.id).await {
            Ok(()) => visible.push(connection),
            Err(AppError::Forbidden) => continue,
            Err(error) => return Err(error),
        }
    }
    let schema = compose(snapshot.revision, visible).map_err(|error| {
        tracing::error!(%error, "Cannot build GraphQL schema");
        AppError::Internal("Cannot build GraphQL schema".into())
    })?;
    let mut request = Request::new(body.query).variables(body.variables.unwrap_or_default());
    request.operation_name = body.operation_name;
    let response = schema.execute(request.data(Caller { state, user })).await;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(response)))
}

fn compose<'a>(
    revision: u64,
    visible: impl IntoIterator<Item = &'a Arc<Connection>>,
) -> Result<Schema, SchemaError> {
    let mut schema = Schema::build("Query", None, None)
        .limit_depth(MAX_DEPTH)
        .limit_complexity(MAX_COMPLEXITY);
    let revision = Value::String(revision.to_string());
    let mut root = Object::new("Query").field(
        Field::new("revision", TypeRef::named_nn(TypeRef::STRING), move |_| {
            FieldFuture::from_value(Some(revision.clone()))
        })
        .description("Registry snapshot revision as a decimal string."),
    );
    let mut visible = visible.into_iter().peekable();
    if visible.peek().is_some() {
        let mut connections = Object::new("Connections");
        for connection in visible {
            let id = &connection.id;
            let connection_type = format!("Connection_{id}");
            let mut connection_object = Object::new(&connection_type);
            let mut queries = BTreeMap::<&str, Vec<usize>>::new();
            for (index, query) in connection.queries.iter().enumerate() {
                queries.entry(&query.name).or_default().push(index);
            }
            for (name, mut variants) in queries {
                let query_type = format!("Variants_{}_{id}_{name}", id.len());
                let mut query_object = Object::new(&query_type);
                variants.sort_unstable_by_key(|&index| &connection.queries[index].variant);
                for index in variants {
                    let query = &connection.queries[index];
                    let row_type = format!(
                        "Row_{}_{id}_{}_{name}_{}",
                        id.len(),
                        name.len(),
                        query.variant
                    );
                    query_object = query_object.field(variant(connection, index, &row_type));
                    schema = schema.register(row(query, row_type));
                }
                connection_object = connection_object.field(namespace(name, query_type));
                schema = schema.register(query_object);
            }
            connections = connections.field(namespace(id, connection_type));
            schema = schema.register(connection_object);
        }
        root = root.field(namespace("connections", "Connections"));
        schema = schema.register(connections);
    }
    schema.register(root).finish()
}

fn namespace(name: &str, ty: impl Into<String>) -> Field {
    Field::new(name, TypeRef::named_nn(ty), |_| {
        FieldFuture::from_value(Some(Value::Null))
    })
}

fn scalar(ty: Scalar) -> &'static str {
    match ty {
        Scalar::String => TypeRef::STRING,
        Scalar::Int => TypeRef::INT,
        Scalar::Float => TypeRef::FLOAT,
        Scalar::Boolean => TypeRef::BOOLEAN,
    }
}

fn row(query: &Query, ty: String) -> Object {
    let mut row = Object::new(ty);
    for (name, &ty) in &query.fields {
        let key = name.clone();
        row = row.field(Field::new(
            name,
            TypeRef::named_nn(scalar(ty)),
            move |ctx| {
                let value = ctx
                    .parent_value
                    .try_downcast_ref::<JsonValue>()
                    .ok()
                    .and_then(|row| row.get(&key))
                    .cloned()
                    .and_then(|value| Value::from_json(value).ok());
                FieldFuture::from_value(value)
            },
        ));
    }
    row
}

fn variant(connection: &Arc<Connection>, index: usize, row_type: &str) -> Field {
    let query = &connection.queries[index];
    let target = Arc::clone(connection);
    let mut field = Field::new(
        &query.variant,
        TypeRef::named_nn_list(row_type),
        move |ctx| {
            let target = Arc::clone(&target);
            FieldFuture::new(async move {
                let query = &target.queries[index];
                let caller = ctx.data::<Caller>()?;
                let result = match arguments(&ctx, query) {
                    Ok(args) => target
                        .call(&caller.state, &caller.user, query, args)
                        .await
                        .map_err(call_error),
                    Err(error) => Err(error),
                };
                match result {
                    Ok(rows) => Ok(Some(FieldValue::list(
                        rows.into_iter().map(FieldValue::owned_any),
                    ))),
                    Err(error) => {
                        // A failed variant is null without discarding successful siblings.
                        let error = error.into_server_error(ctx.ctx.item.pos);
                        ctx.add_error(ctx.set_error_path(error));
                        Ok(None)
                    }
                }
            })
        },
    )
    .description(format!("Query contract version: {}.", query.version));
    for (name, &ty) in &query.inputs {
        field = field.argument(InputValue::new(name, TypeRef::named_nn(scalar(ty))));
    }
    field
}

fn arguments(ctx: &ResolverContext<'_>, query: &Query) -> async_graphql::Result<JsonValue> {
    let mut args = serde_json::Map::new();
    for (name, &ty) in &query.inputs {
        let value = ctx.args.try_get(name)?;
        let value = if ty == Scalar::Int {
            let n = i32::try_from(value.i64()?).map_err(|_| {
                Error::new(format!("Argument {name} must be a signed 32-bit integer"))
            })?;
            JsonValue::from(n)
        } else {
            serde_json::to_value(value.as_value()).map_err(|error| Error::new(error.to_string()))?
        };
        args.insert(name.clone(), value);
    }
    Ok(JsonValue::Object(args))
}

fn call_error(error: AppError) -> Error {
    let (message, code) = match error {
        AppError::Unauthorized => ("Sign-in required", "UNAUTHENTICATED"),
        AppError::Forbidden => ("Query permission denied", "FORBIDDEN"),
        AppError::BadRequest(_) | AppError::BadRequestWithDetails(..) | AppError::Validation(_) => {
            ("Invalid query arguments", "BAD_USER_INPUT")
        }
        AppError::BadGateway(_) => ("Integration query failed", "UPSTREAM_ERROR"),
        _ => ("Query failed", "INTERNAL_SERVER_ERROR"),
    };
    Error::new(message).extend_with(|_, extensions| extensions.set("code", code))
}

#[cfg(test)]
mod tests;
