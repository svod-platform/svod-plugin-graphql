mod batch;
mod cache;
mod dto;
mod execution;
mod report;
mod saved;

use execution::{historical, run};

use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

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
    http::{HeaderMap, header},
    response::IntoResponse,
    routing::post,
};
use serde::Deserialize;
use serde_json::Value as JsonValue;
use svod_kernel::{
    AppState,
    domain::access::AuthUser,
    error::{ApiResult, AppError},
    platform::{Platform, Port},
    plugin::{Plugin, PluginDep, PluginManifest, StaticPermissions},
    session::CurrentUser,
};
use svod_plugin_host::{Connection, GraphqlExecutor, Query, Registry, Relation, Scalar, Snapshot};
use svod_plugin_rbac::{PermissionSet, authorize_all};
use utoipa::{OpenApi, ToSchema};

const MAX_BODY_BYTES: usize = 64 * 1024;
const MAX_DEPTH: usize = 16;
const MAX_COMPLEXITY: usize = 512;
const MAX_CALLS: usize = 64;
const MAX_COST: usize = 100_000;
const QUERY_ACTION: &str = "queries.execute";

pub struct GraphqlPlugin;
/// Optional static source for GraphQL. A single `load` call receives up to
/// `Connection::MAX_BATCH_SIZE` keys of one variant. Return one result per key in the same order.
/// Account for record access restrictions for the given user.
#[async_trait::async_trait]
pub trait StaticQuerySource: Send + Sync {
    fn id(&self) -> &str;
    fn queries(&self) -> &[Query];
    async fn load(
        &self,
        user: &AuthUser,
        query: &Query,
        keys: &[JsonValue],
    ) -> ApiResult<Vec<ApiResult<Vec<JsonValue>>>>;
}

#[derive(Clone)]
pub struct GraphqlSourcesPlugin(Arc<[Arc<dyn StaticQuerySource>]>);

svod_kernel::port!(GraphqlSourcesPlugin, "GraphqlStaticQuerySources");

impl GraphqlSourcesPlugin {
    pub fn new(sources: Vec<Arc<dyn StaticQuerySource>>) -> anyhow::Result<Self> {
        anyhow::ensure!(!sources.is_empty(), "No GraphQL sources");
        let mut ids = HashSet::new();
        for source in &sources {
            anyhow::ensure!(
                ids.insert(source.id()),
                "GraphQL source {} is listed more than once",
                source.id()
            );
            Query::validate_catalog(source.id(), source.queries())?;
            anyhow::ensure!(
                !source.queries().is_empty() && !source.queries().iter().any(|q| q.publish),
                "GraphQL source {} must declare queries without publishing history",
                source.id()
            );
        }
        Ok(Self(sources.into()))
    }
}

#[async_trait::async_trait]
impl Plugin for GraphqlSourcesPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "graphql-sources",
            name: "Additional GraphQL sources",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            deps: &[PluginDep {
                id: "graphql",
                version: "0.1",
            }],
            default_enabled: true,
            requires: &[],
            provides: &[Self::NAME],
            features: &[],
        }
    }

    async fn provide_ports(&self, platform: &mut Platform) -> anyhow::Result<()> {
        let permissions = platform.get::<StaticPermissions>();
        for source in self.0.iter() {
            for query in source.queries() {
                for key in &query.required_permissions {
                    anyhow::ensure!(
                        permissions.as_ref().is_some_and(|p| p.contains(key)),
                        "Undeclared static permission {key} for {}.{}.{}",
                        source.id(),
                        query.name,
                        query.variant
                    );
                }
            }
        }
        platform.provide(Arc::new(self.clone()));
        Ok(())
    }

    fn routes(&self) -> Router<AppState> {
        Router::new()
    }
}

#[async_trait::async_trait]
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
            provides: &[<dyn GraphqlExecutor>::NAME, cache::Caches::NAME],
            features: &["graphql"],
        }
    }

    async fn provide_ports(&self, platform: &mut Platform) -> anyhow::Result<()> {
        platform.provide::<dyn GraphqlExecutor>(Arc::new(GraphqlPlugin));
        platform.provide(Arc::new(cache::Caches::default()));
        Ok(())
    }

    fn migrations(&self) -> &'static [svod_kernel::migrations::Migration] {
        saved::MIGRATIONS
    }

    fn wire(&self, state: &AppState) {
        report::jobs::wire(state);
    }

    fn routes(&self) -> Router<AppState> {
        saved::routes()
            .merge(report::jobs::routes())
            .route("/graphql", post(execute))
            .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
    }

    fn openapi(&self) -> Option<utoipa::openapi::OpenApi> {
        let mut api = Api::openapi();
        api.merge(saved::Api::openapi());
        api.merge(report::jobs::Api::openapi());
        Some(api)
    }
}

#[derive(OpenApi)]
#[openapi(paths(execute), components(schemas(GraphqlRequest, GraphqlResponse)))]
struct Api;

#[derive(Deserialize, serde::Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct GraphqlRequest {
    query: String,
    operation_name: Option<String>,
    #[schema(value_type = Option<BTreeMap<String, serde_json::Value>>)]
    variables: Option<Variables>,
    #[schema(minimum = 0, maximum = 300)]
    cache_seconds: Option<u32>,
}

// Schema for the envelope serialized by async_graphql::Response.
#[allow(dead_code)]
#[derive(ToSchema)]
struct GraphqlResponse {
    #[schema(required = true)]
    data: Option<BTreeMap<String, serde_json::Value>>,
    #[schema(nullable = false)]
    errors: Option<Vec<GraphqlError>>,
    #[schema(nullable = false)]
    extensions: Option<BTreeMap<String, serde_json::Value>>,
}

#[allow(dead_code)]
#[derive(ToSchema)]
struct GraphqlError {
    message: String,
    #[schema(nullable = false)]
    locations: Option<Vec<GraphqlLocation>>,
    #[schema(nullable = false)]
    path: Option<Vec<GraphqlPathSegment>>,
    #[schema(nullable = false)]
    extensions: Option<BTreeMap<String, serde_json::Value>>,
}

#[allow(dead_code)]
#[derive(ToSchema)]
struct GraphqlLocation {
    line: usize,
    column: usize,
}

#[allow(dead_code)]
#[derive(Deserialize, ToSchema)]
#[serde(untagged)]
enum GraphqlPathSegment {
    Field(String),
    Index(usize),
}

struct Caller {
    state: AppState,
    user: AuthUser,
    calls: AtomicUsize,
    loads: batch::Loads,
    cost: AtomicUsize,
    validate_only: bool,
    cacheable: Arc<AtomicBool>,
    incomplete: Arc<AtomicBool>,
    dataset_heads: Option<Arc<std::sync::Mutex<BTreeMap<String, uuid::Uuid>>>>,
}

impl Caller {
    fn new(state: AppState, user: AuthUser) -> Self {
        Self {
            state,
            user,
            calls: AtomicUsize::new(0),
            loads: batch::Loads::default(),
            cost: AtomicUsize::new(MAX_COST),
            validate_only: false,
            cacheable: Arc::new(AtomicBool::new(true)),
            incomplete: Arc::new(AtomicBool::new(false)),
            dataset_heads: None,
        }
    }

    fn charge(&self, cost: usize) -> async_graphql::Result<()> {
        self.cost
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(cost)
            })
            .map(|_| svod_kernel::telemetry::count("graphql.cost", "compute", cost as u64))
            .map_err(|_| {
                Error::new("Operation exceeds the query cost limit")
                    .extend_with(|_, ext| ext.set("code", "COST_LIMIT"))
            })
    }
}

fn reserve_call(calls: &AtomicUsize) -> async_graphql::Result<()> {
    if calls.fetch_add(1, Ordering::Relaxed) >= MAX_CALLS {
        return Err(Error::new("Operation exceeds the integration call limit")
            .extend_with(|_, ext| ext.set("code", "CALL_LIMIT")));
    }
    Ok(())
}

#[utoipa::path(post, path = "/api/v1/graphql", tag = "GraphQL",
    request_body = GraphqlRequest,
    params(("Cache-Control" = Option<String>, Header, description = "Explicit stale results: max-stale=seconds (1–300), for cacheable complete data")),
    responses(
        (status = 200, description = "GraphQL data and/or errors. Use introspection to discover permitted queries.",
            body = GraphqlResponse, headers(("Cache-Control" = String))),
        (status = 400, description = "Malformed JSON", body = String, content_type = "text/plain"),
        (status = 401, description = "Sign-in required"),
        (status = 409, description = "Registry changed during cache lookup", body = svod_kernel::error::ErrorBody),
        (status = 413, description = "Request body exceeds 64 KiB", body = String, content_type = "text/plain"),
        (status = 415, description = "Expected a JSON request", body = String, content_type = "text/plain"),
        (status = 422, description = "Invalid GraphQL request envelope", body = String, content_type = "text/plain"),
        (status = 500, description = "Cannot build the GraphQL schema")
    )
)]
async fn execute(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    headers: HeaderMap,
    Json(body): Json<GraphqlRequest>,
) -> ApiResult<impl IntoResponse> {
    let response = run(state, user, body, execution::max_stale(&headers)).await?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(response)))
}

async fn execute_operation(
    state: AppState,
    user: AuthUser,
    snapshot: &Snapshot,
    request: Request,
) -> ApiResult<async_graphql::Response> {
    let schema = schema_for(&state, &user, snapshot).await?;
    Ok(schema.execute(request.data(Caller::new(state, user))).await)
}

async fn schema_for(state: &AppState, user: &AuthUser, snapshot: &Snapshot) -> ApiResult<Schema> {
    let visible = visible_targets(state, user, snapshot).await?;
    let result = if let Some(cache) = state.get::<cache::Caches>() {
        let key = (
            snapshot.revision,
            visible
                .iter()
                .map(|(target, variants)| {
                    (
                        target.id().to_owned(),
                        variants.clone(),
                        target.live_identity(),
                    )
                })
                .collect(),
        );
        let salt = cache.ttl_salt(&key);
        cache
            .schemas
            .get_or_build(key, salt, || compose(snapshot.revision, visible))
    } else {
        compose(snapshot.revision, visible)
    };
    result.map_err(|error| {
        tracing::error!(%error, "Cannot build GraphQL schema");
        AppError::Internal("Cannot build GraphQL schema".into())
    })
}

async fn visible_targets(
    state: &AppState,
    user: &AuthUser,
    snapshot: &Snapshot,
) -> ApiResult<Vec<(Target, Vec<usize>)>> {
    let sources = state.get::<GraphqlSourcesPlugin>();
    let mut visible = Vec::new();
    if sources.is_some() || snapshot.connections.values().any(|c| !c.queries.is_empty()) {
        let permissions = PermissionSet::load(state, user).await?;
        let targets = snapshot
            .connections
            .values()
            .filter(|connection| !connection.queries.is_empty())
            .map(|connection| Target::Dynamic(Arc::clone(connection)))
            .chain(
                sources
                    .iter()
                    .flat_map(|sources| sources.0.iter())
                    .filter(|source| !snapshot.connections.contains_key(source.id()))
                    .map(|source| Target::Static(Arc::clone(source))),
            );
        visible.extend(targets.filter_map(|target| {
            let id = target.id();
            if !permissions.allows(QUERY_ACTION, id) {
                return None;
            }
            let variants: Vec<_> = target
                .queries()
                .iter()
                .enumerate()
                .filter(|(_, query)| permissions.allows_all(&query.required_permissions, id))
                .map(|(index, _)| index)
                .collect();
            (!variants.is_empty()).then_some((target, variants))
        }));
    }
    Ok(visible)
}

#[derive(Clone)]
enum Target {
    Dynamic(Arc<Connection>),
    Static(Arc<dyn StaticQuerySource>),
}

#[derive(Clone)]
enum SchemaTarget {
    Dynamic(Weak<Connection>),
    Static(Arc<dyn StaticQuerySource>),
}

impl SchemaTarget {
    fn resolve(&self) -> async_graphql::Result<Target> {
        match self {
            Self::Dynamic(connection) => connection
                .upgrade()
                .map(Target::Dynamic)
                .ok_or_else(|| call_error(AppError::NotFound)),
            Self::Static(source) => Ok(Target::Static(source.clone())),
        }
    }
}

impl Target {
    fn schema_ref(&self) -> SchemaTarget {
        match self {
            Self::Dynamic(connection) => SchemaTarget::Dynamic(Arc::downgrade(connection)),
            Self::Static(source) => SchemaTarget::Static(source.clone()),
        }
    }

    // A recovered process can have the same persisted revision and a different connection.
    fn live_identity(&self) -> usize {
        match self {
            Self::Dynamic(connection) => Arc::as_ptr(connection) as usize,
            Self::Static(_) => 0,
        }
    }
    fn id(&self) -> &str {
        match self {
            Self::Dynamic(connection) => &connection.id,
            Self::Static(source) => source.id(),
        }
    }

    fn queries(&self) -> &[Query] {
        match self {
            Self::Dynamic(connection) => &connection.queries,
            Self::Static(source) => source.queries(),
        }
    }

    async fn call(
        &self,
        caller: &Caller,
        query: &Query,
        args: JsonValue,
    ) -> ApiResult<Vec<JsonValue>> {
        self.note_cache_scope(caller);
        match self {
            Self::Dynamic(connection) => {
                connection
                    .call(&caller.state, &caller.user, query, args)
                    .await
            }
            Self::Static(_) => {
                query.validate_args(&args)?;
                let mut results = self.call_batch(caller, query, &[args]).await?;
                results.pop().ok_or_else(batch::invalid_reply)?
            }
        }
    }

    fn result_cache_safe(&self) -> bool {
        matches!(self, Self::Dynamic(connection) if connection.graph_result_cache_safe())
    }

    fn note_cache_scope(&self, caller: &Caller) {
        if !self.result_cache_safe() {
            caller.cacheable.store(false, Ordering::Relaxed);
        }
    }

    fn batch_size(&self) -> usize {
        match self {
            Self::Dynamic(connection) if !connection.supports_query_batch() => 1,
            _ => Connection::MAX_BATCH_SIZE,
        }
    }

    async fn call_batch(
        &self,
        caller: &Caller,
        query: &Query,
        args: &[JsonValue],
    ) -> ApiResult<Vec<ApiResult<Vec<JsonValue>>>> {
        self.note_cache_scope(caller);
        match self {
            Self::Dynamic(connection) if !connection.supports_query_batch() => {
                let [arg] = args else {
                    return Err(batch::invalid_reply());
                };
                Ok(vec![
                    connection
                        .call(&caller.state, &caller.user, query, arg.clone())
                        .await,
                ])
            }
            Self::Dynamic(connection) => {
                connection
                    .call_batch(&caller.state, &caller.user, query, args)
                    .await
            }
            Self::Static(source) => {
                Registry::authorize_query_scope(&caller.state, &caller.user, source.id()).await?;
                authorize_all(
                    &caller.state,
                    &caller.user,
                    source.id(),
                    &query.required_permissions,
                )
                .await?;
                let results = source.load(&caller.user, query, args).await?;
                if results.len() != args.len() {
                    return Err(batch::invalid_reply());
                }
                Ok(results
                    .into_iter()
                    .map(|result| {
                        let rows = result?;
                        query.validate_rows(&rows)?;
                        Ok(rows)
                    })
                    .collect())
            }
        }
    }
}

fn compose(revision: u64, visible: Vec<(Target, Vec<usize>)>) -> Result<Schema, SchemaError> {
    let mut schema = Schema::build("Query", None, None)
        .register(async_graphql::dynamic::Scalar::new("JSON"))
        .limit_depth(MAX_DEPTH)
        .limit_complexity(MAX_COMPLEXITY)
        .extension(dto::NullableListItems)
        .extension(execution::Preflight);
    let revision_value = Value::String(revision.to_string());
    let mut root = Object::new("Query").field(
        Field::new("revision", TypeRef::named_nn(TypeRef::STRING), move |_| {
            FieldFuture::from_value(Some(revision_value.clone()))
        })
        .description("Registry snapshot revision as a decimal string."),
    );
    let report_targets: Arc<[(SchemaTarget, Vec<usize>)]> = visible
        .iter()
        .map(|(target, allowed)| (target.schema_ref(), allowed.clone()))
        .collect();
    root = root
        .field(report::field(report_targets.clone(), revision, false))
        .field(report::field(report_targets, revision, true));
    if !visible.is_empty() {
        let has_links = visible.iter().any(|(target, variants)| {
            variants
                .iter()
                .any(|&index| !target.queries()[index].inputs.is_empty())
        });
        let mut connections = Object::new("Connections");
        let mut links = Object::new("LinkedConnections");
        let mut dto_types = Vec::new();
        for (target_index, (connection, allowed)) in visible.iter().enumerate() {
            let id = connection.id();
            let contracts = connection.queries();
            let connection_type = format!("Connection_{id}");
            let mut connection_object = Object::new(&connection_type);
            let linked_type = format!("LinkedConnection_{id}");
            let mut linked_object = Object::new(&linked_type);
            let mut linkable = false;
            let mut queries = BTreeMap::<&str, Vec<usize>>::new();
            for &index in allowed {
                queries
                    .entry(&contracts[index].name)
                    .or_default()
                    .push(index);
            }
            for (name, mut variants) in queries {
                let query_type = format!("Variants_{}_{id}_{name}", id.len());
                let mut query_object = Object::new(&query_type);
                let linked_query_type = format!("Linked{query_type}");
                let mut linked_query = Object::new(&linked_query_type);
                let mut has_inputs = false;
                variants.sort_unstable_by_key(|&index| &contracts[index].variant);
                for index in variants {
                    let query = &contracts[index];
                    let row_type = row_type(id, query);
                    let key = (target_index, index);
                    let mut field = variant(
                        &query.variant,
                        connection,
                        key,
                        &row_type,
                        Invocation::Direct,
                    );
                    for argument in dto::input_fields(
                        &query.inputs,
                        &format!("Input_{row_type}"),
                        &mut dto_types,
                    ) {
                        field = field.argument(argument);
                    }
                    query_object = query_object.field(field);
                    if !query.inputs.is_empty() {
                        has_inputs = true;
                        let mut field =
                            variant(&query.variant, connection, key, &row_type, Invocation::Join);
                        for (name, ty) in &query.inputs {
                            let ty = if matches!(ty, Scalar::Optional(_)) {
                                TypeRef::named(TypeRef::STRING)
                            } else {
                                TypeRef::named_nn(TypeRef::STRING)
                            };
                            field = field.argument(InputValue::new(name, ty));
                        }
                        linked_query = linked_query.field(field);
                    }
                    let mut output = dto::output_object(&query.fields, row_type, &mut dto_types);
                    for (name, relation) in &query.relations {
                        if let Some((index, (target, allowed))) = visible
                            .iter()
                            .enumerate()
                            .find(|(_, (target, _))| target.id() == relation.connection)
                            && let Some((variant_index, contract)) = allowed
                                .iter()
                                .map(|&index| (index, &target.queries()[index]))
                                .find(|(_, contract)| relation.matches_target(query, contract))
                        {
                            output = output.field(variant(
                                name,
                                target,
                                (index, variant_index),
                                &self::row_type(target.id(), contract),
                                Invocation::Relation(Arc::new(relation.clone())),
                            ));
                        }
                    }
                    if has_links && !query.fields.contains_key("_join") {
                        output =
                            output.field(link_namespace("_join", "LinkedConnections").description(
                                "Map each target input to the name of a field in this row.",
                            ));
                    }
                    schema = schema.register(output);
                }
                if has_inputs {
                    linkable = true;
                    linked_object = linked_object.field(link_namespace(name, linked_query_type));
                    schema = schema.register(linked_query);
                }
                connection_object = connection_object.field(namespace(name, query_type));
                schema = schema.register(query_object);
            }
            if linkable {
                links = links.field(link_namespace(id, linked_type));
                schema = schema.register(linked_object);
            }
            connections = connections.field(namespace(id, connection_type));
            schema = schema.register(connection_object);
        }
        if has_links {
            schema = schema.register(links);
        }
        root = root.field(namespace("connections", "Connections"));
        schema = schema.register(connections);
        for ty in dto_types {
            schema = schema.register(ty);
        }
    }
    schema.register(root).finish()
}

fn namespace(name: &str, ty: impl Into<String>) -> Field {
    Field::new(name, TypeRef::named_nn(ty), |_| {
        FieldFuture::from_value(Some(Value::Null))
    })
}

fn link_namespace(name: &str, ty: impl Into<String>) -> Field {
    Field::new(name, TypeRef::named_nn(ty), |ctx| {
        FieldFuture::new(async move {
            let parent = ctx.parent_value.try_downcast_ref::<Row>()?;
            Ok(Some(FieldValue::borrowed_any(parent)))
        })
    })
}

fn row_type(id: &str, query: &Query) -> String {
    format!(
        "Row_{}_{id}_{}_{}_{}",
        id.len(),
        query.name.len(),
        query.name,
        query.variant
    )
}

struct Row {
    rows: Arc<Vec<JsonValue>>,
    index: usize,
}

impl Row {
    fn get(&self, key: &str) -> Option<&JsonValue> {
        self.rows[self.index].get(key)
    }

    fn list(rows: Arc<Vec<JsonValue>>) -> FieldValue<'static> {
        FieldValue::list((0..rows.len()).map(|index| {
            FieldValue::owned_any(Self {
                rows: Arc::clone(&rows),
                index,
            })
        }))
    }
}

#[derive(Clone)]
enum Invocation {
    Direct,
    Join,
    Relation(Arc<Relation>),
}

fn variant(
    name: &str,
    connection: &Target,
    key: (usize, usize),
    row_type: &str,
    invocation: Invocation,
) -> Field {
    let version = connection.queries()[key.1].version;
    let target = connection.schema_ref();
    Field::new(name, TypeRef::named_nn_list(row_type), move |ctx| {
        let target = target.clone();
        let invocation = invocation.clone();
        FieldFuture::new(async move {
            let target = target.resolve()?;
            let query = &target.queries()[key.1];
            let caller = ctx.data::<Caller>()?;
            let args = match &invocation {
                Invocation::Direct => dto::arguments(&ctx, query),
                Invocation::Join => linked_arguments(&ctx, query),
                Invocation::Relation(relation) => relation_arguments(&ctx, relation),
            };
            if caller.validate_only {
                args?;
                return Ok(Some(Row::list(Arc::new(Vec::new()))));
            }
            let result = match args.and_then(|args| {
                reserve_call(&caller.calls)?;
                Ok(args)
            }) {
                Ok(args) if matches!(invocation, Invocation::Direct) => target
                    .call(caller, query, args)
                    .await
                    .map(Arc::new)
                    .map_err(call_error),
                Ok(args) => caller.loads.load(caller, &target, key, query, args).await,
                Err(error) => Err(error),
            };
            match result {
                Ok(rows) => {
                    let width = ctx.item.node.selection_set.node.items.len().max(1);
                    caller.charge(rows.len().saturating_mul(width))?;
                    if query.inputs.contains_key("cursor")
                        && query.fields.contains_key("items")
                        && query.fields.contains_key("next")
                        && rows
                            .iter()
                            .any(|row| row.get("next").is_some_and(|next| !next.is_null()))
                    {
                        caller.incomplete.store(true, Ordering::Relaxed);
                    }
                    Ok(Some(Row::list(rows)))
                }
                Err(error) => {
                    // A failed variant is null without discarding successful siblings.
                    let error = error.into_server_error(ctx.ctx.item.pos);
                    ctx.add_error(ctx.set_error_path(error));
                    Ok(None)
                }
            }
        })
    })
    .description(format!("Query contract version: {version}."))
}

fn relation_arguments(
    ctx: &ResolverContext<'_>,
    relation: &Relation,
) -> async_graphql::Result<JsonValue> {
    let source = ctx.parent_value.try_downcast_ref::<Row>()?;
    Ok(JsonValue::Object(
        relation
            .keys
            .iter()
            .filter_map(|(input, key)| Some((input.clone(), source.get(key)?.clone())))
            .collect(),
    ))
}

fn linked_arguments(ctx: &ResolverContext<'_>, query: &Query) -> async_graphql::Result<JsonValue> {
    let source = ctx.parent_value.try_downcast_ref::<Row>()?;
    let mut args = serde_json::Map::new();
    for (input, ty) in &query.inputs {
        let optional = matches!(ty, Scalar::Optional(_));
        let Some(key) = ctx.args.get(input) else {
            if optional {
                continue;
            }
            return Err(bad_join_key(input));
        };
        let key = key.string()?;
        match source.get(key) {
            Some(value) => {
                args.insert(input.clone(), value.clone());
            }
            None => return Err(bad_join_key(input)),
        }
    }
    Ok(JsonValue::Object(args))
}

fn bad_join_key(input: &str) -> Error {
    Error::new(format!("Unknown parent field for {input}"))
        .extend_with(|_, ext| ext.set("code", "BAD_USER_INPUT"))
}

fn call_error(error: AppError) -> Error {
    if let AppError::RateLimited(delay) | AppError::UpstreamRateLimited(delay) = error {
        return Error::new("Integration rate limited").extend_with(|_, ext| {
            ext.set("code", "RATE_LIMITED");
            ext.set("state", "error");
            ext.set("retryAfter", delay);
        });
    }
    let (message, code) = match error {
        AppError::Unauthorized => ("Sign-in required", "UNAUTHENTICATED"),
        AppError::Forbidden => ("Query permission denied", "FORBIDDEN"),
        AppError::BadRequest(_) | AppError::BadRequestWithDetails(..) | AppError::Validation(_) => {
            ("Invalid query arguments", "BAD_USER_INPUT")
        }
        AppError::BadGateway(_) => ("Integration query failed", "UPSTREAM_ERROR"),
        AppError::NotConfigured(_) => ("Integration unavailable", "UNAVAILABLE"),
        AppError::NotFound => ("Data not loaded", "NOT_LOADED"),
        _ => ("Query failed", "INTERNAL_SERVER_ERROR"),
    };
    Error::new(message).extend_with(|_, extensions| {
        extensions.set("code", code);
        extensions.set(
            "state",
            match code {
                "FORBIDDEN" | "UNAUTHENTICATED" => "forbidden",
                "NOT_LOADED" => "not_loaded",
                _ => "error",
            },
        );
    })
}

#[cfg(test)]
mod tests;
