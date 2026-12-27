use async_graphql::{
    Response,
    extensions::{Extension, ExtensionContext, ExtensionFactory, NextExecute},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};
use svod_kernel::{cache::Cache, storage::internal};
use svod_plugin_host::QueryHistory;

use super::*;

pub(super) struct Preflight;

impl ExtensionFactory for Preflight {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Self)
    }
}

#[async_trait::async_trait]
impl Extension for Preflight {
    // async-graphql has selected and validated the operation, but has not called a resolver yet.
    async fn execute(
        &self,
        ctx: &ExtensionContext<'_>,
        name: Option<&str>,
        next: NextExecute<'_>,
    ) -> Response {
        if ctx.data_opt::<Preflight>().is_some() {
            Response::new(Value::Boolean(true))
        } else {
            next.run(ctx, name).await
        }
    }
}

impl GraphqlRequest {
    fn request(self) -> Request {
        let mut request = Request::new(self.query).variables(self.variables.unwrap_or_default());
        request.operation_name = self.operation_name;
        request
    }
}

pub(super) async fn authorize_history(
    caller: &Caller,
    conn: &Arc<Connection>,
    query: &Query,
) -> ApiResult<Arc<Snapshot>> {
    if conn.personal() || !conn.allows_history(query) {
        return Err(AppError::NotFound);
    }
    let state = &caller.state;
    let user = &caller.user;
    let snapshot = state.require::<Registry>().snapshot();
    let active = snapshot
        .connections
        .get(&conn.id)
        .ok_or(AppError::NotFound)?;
    if !Arc::ptr_eq(active, conn) {
        return Err(AppError::Conflict("connection registry changed".into()));
    }
    conn.authorize_query(state, user, query).await?;
    svod_plugin_rbac::authorize(state, user, "history.read", &conn.id).await?;
    conn.authorize_history_dependencies(state, user, &snapshot)
        .await?;
    Ok(snapshot)
}

pub(super) async fn historical(
    caller: &Caller,
    target: &Target,
    query: &Query,
    args: &JsonValue,
    sample: i64,
    max_age: Option<u32>,
) -> ApiResult<Option<(Vec<JsonValue>, bool)>> {
    let Target::Dynamic(conn) = target else {
        return Ok(None);
    };
    if conn.personal() || !conn.allows_history(query) || sample < 0 {
        return Ok(None);
    }
    let snapshot = authorize_history(caller, conn, query).await?;
    query.validate_args(args)?;
    let Some(history) = caller.state.get::<dyn QueryHistory>() else {
        return Ok(None);
    };
    let Some(record) = history
        .read_sample(
            &caller.state,
            &caller.user,
            &snapshot,
            conn,
            query,
            args,
            sample,
        )
        .await?
    else {
        return Ok(None);
    };
    query.validate_rows(&record.rows)?;
    let stale = match max_age {
        Some(seconds) => {
            caller.cacheable.store(false, Ordering::Relaxed);
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(internal)?
                .as_millis();
            now.saturating_sub(record.captured_ms.max(0) as u128) > u128::from(seconds) * 1000
        }
        None => false,
    };
    if stale {
        authorize_history(caller, conn, query).await?;
    }
    if !Arc::ptr_eq(&snapshot, &caller.state.require::<Registry>().snapshot()) {
        return Err(AppError::Conflict("connection registry changed".into()));
    }
    Ok(Some((record.rows, stale)))
}

const MAX_STALE_SECONDS: u64 = 300;

pub(super) fn max_stale(headers: &HeaderMap) -> u64 {
    headers
        .get_all(header::CACHE_CONTROL)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|directive| directive.trim().split_once('='))
        .filter(|(name, _)| name.trim().eq_ignore_ascii_case("max-stale"))
        .filter_map(|(_, value)| value.trim().parse::<u64>().ok())
        .find(|&seconds| (1..=MAX_STALE_SECONDS).contains(&seconds))
        .unwrap_or_default()
}

fn unix_seconds() -> ApiResult<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|age| age.as_secs())
        .map_err(internal)
}

#[derive(Deserialize, serde::Serialize)]
struct CachedResult {
    result: JsonValue,
    dataset_heads: BTreeMap<String, uuid::Uuid>,
    created: u64,
    fresh_until: u64,
}

impl CachedResult {
    async fn read(
        self,
        now: u64,
        max_stale: u64,
        expected_access: &str,
        current_access: impl Future<Output = ApiResult<String>>,
    ) -> ApiResult<Option<(JsonValue, bool)>> {
        let stale = now >= self.fresh_until;
        if self.result.get("data").is_none()
            || self.result.get("errors").is_some()
            || (stale && (max_stale == 0 || now - self.fresh_until >= max_stale))
            || current_access.await? != expected_access
        {
            return Ok(None);
        }
        let mut result = self.result;
        if stale {
            result["extensions"]["cache"] = json!({
                "state": "stale",
                "ageSeconds": now.saturating_sub(self.created),
                "staleSeconds": now - self.fresh_until,
            });
        }
        Ok(Some((result, stale)))
    }
}

struct CachedExecution {
    state: AppState,
    user: AuthUser,
    snapshot: Arc<Snapshot>,
    access: String,
    key: String,
    cache: Arc<dyn Cache>,
    fresh_seconds: u64,
}

impl CachedExecution {
    async fn read(&self, max_stale: u64) -> ApiResult<Option<(JsonValue, bool)>> {
        let Ok(Some(bytes)) = self.cache.get(&self.key).await else {
            svod_kernel::telemetry::count("cache.miss", "graphql", 1);
            return Ok(None);
        };
        let Ok(entry) = serde_json::from_slice::<CachedResult>(&bytes) else {
            return Ok(None);
        };
        // The atomic head change also invalidates the result if a replica missed the publication event.
        if !self
            .state
            .require::<Registry>()
            .snapshot_dependencies_current(&entry.dataset_heads)
            .await
        {
            svod_kernel::telemetry::count("cache.invalidated", "graphql", 1);
            return Ok(None);
        }
        let hit = entry
            .read(
                unix_seconds()?,
                max_stale,
                &self.access,
                self.current_access(),
            )
            .await?;
        let metric = match &hit {
            Some((_, false)) => "cache.hit",
            Some((_, true)) => "cache.stale",
            None => "cache.miss",
        };
        svod_kernel::telemetry::count(metric, "graphql", 1);
        Ok(hit)
    }

    async fn current_access(&self) -> ApiResult<String> {
        self.state
            .require::<Registry>()
            .access_key(&self.state, &self.user, &self.snapshot)
            .await
    }

    async fn refresh(self, body: GraphqlRequest) -> ApiResult<JsonValue> {
        let schema = schema_for(&self.state, &self.user, &self.snapshot).await?;
        let mut caller = Caller::new(self.state.clone(), self.user.clone());
        let heads = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
        caller.dataset_heads = Some(heads.clone());
        let cacheable = caller.cacheable.clone();
        let incomplete = caller.incomplete.clone();
        let response = schema.execute(body.request().data(caller)).await;
        let success = response.errors.is_empty()
            && cacheable.load(Ordering::Relaxed)
            && !incomplete.load(Ordering::Relaxed);
        let result = serde_json::to_value(response).map_err(internal)?;
        if success && self.current_access().await? == self.access {
            let created = unix_seconds()?;
            let entry = CachedResult {
                result,
                dataset_heads: std::mem::take(
                    &mut *heads
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                ),
                created,
                fresh_until: created + self.fresh_seconds,
            };
            let bytes = serde_json::to_vec(&entry).map_err(internal)?;
            if bytes.len() <= 1024 * 1024
                && let Err(error) = self
                    .cache
                    .set(&self.key, &bytes, self.fresh_seconds + MAX_STALE_SECONDS)
                    .await
            {
                tracing::warn!(%error, "GraphQL cache write failed");
            }
            return Ok(entry.result);
        }
        Ok(result)
    }
}

pub(super) async fn run(
    state: AppState,
    user: AuthUser,
    body: GraphqlRequest,
    max_stale: u64,
) -> ApiResult<JsonValue> {
    let start = std::time::Instant::now();
    let result = run_request(state, user, body, max_stale).await;
    svod_kernel::telemetry::observe(
        "graphql",
        "execute",
        start.elapsed(),
        result
            .as_ref()
            .is_ok_and(|response| response.get("errors").is_none()),
    );
    result
}

async fn run_request(
    state: AppState,
    user: AuthUser,
    body: GraphqlRequest,
    max_stale: u64,
) -> ApiResult<JsonValue> {
    if user.is_guest() || user.uid().is_empty() {
        return Err(AppError::Unauthorized);
    }
    let ttl = body.cache_seconds.unwrap_or_default();
    if ttl > 300 {
        return Ok(
            json!({"data":null,"errors":[{"message":"Expected cacheSeconds 0..300","extensions":{"code":"BAD_USER_INPUT"}}]}),
        );
    }
    let registry = state.require::<Registry>();
    let snapshot = registry.snapshot();
    let Some((cache, caches)) = state
        .get::<dyn Cache>()
        .zip(state.get::<cache::Caches>())
        .filter(|_| ttl > 0 && state.get::<GraphqlSourcesPlugin>().is_none())
    else {
        let response = execute_operation(state, user, &snapshot, body.request()).await?;
        return serde_json::to_value(response).map_err(internal);
    };
    let digest = Sha256::digest(serde_json::to_vec(&body).map_err(internal)?);
    let access = registry.access_key(&state, &user, &snapshot).await?;
    let execution = CachedExecution {
        state,
        user,
        snapshot,
        key: format!("graphql:v4:{access}:{digest:x}"),
        access,
        cache,
        fresh_seconds: cache::jitter(ttl, caches.ttl_salt(&digest[..])),
    };
    if max_stale > 0
        && let Some((result, stale)) = execution.read(max_stale).await?
    {
        if stale && let Some(flight) = caches.flight(&execution.key, false).await {
            tokio::spawn(async move {
                let _flight = flight;
                if let Err(error) = execution.refresh(body).await {
                    tracing::debug!(%error, "GraphQL cache refresh skipped");
                }
            });
        }
        return Ok(result);
    }
    let _flight = caches.flight(&execution.key, true).await;
    if let Some((result, _)) = execution.read(0).await? {
        return Ok(result);
    }
    execution.refresh(body).await
}

#[cfg(test)]
mod tests {
    use std::future::ready;

    use super::*;

    #[tokio::test]
    async fn stale_cache_requires_opt_in_and_current_access() -> ApiResult<()> {
        let entry = || CachedResult {
            dataset_heads: BTreeMap::new(),
            result: json!({"data":{"records":[{"id":7}]}}),
            created: 90,
            fresh_until: 100,
        };
        let matching = || ready(Ok("grants-and-current-revision".into()));
        let expected = "grants-and-current-revision";
        assert!(entry().read(101, 0, expected, matching()).await?.is_none());
        assert!(entry().read(110, 10, expected, matching()).await?.is_none());
        assert!(
            entry()
                .read(101, 10, expected, ready(Ok("revoked-or-replaced".into())))
                .await?
                .is_none()
        );
        let actual = entry().read(101, 10, expected, matching()).await?;
        assert_eq!(
            actual,
            Some((
                json!({
                    "data":{"records":[{"id":7}]},
                    "extensions":{"cache":{"state":"stale","ageSeconds":11,"staleSeconds":1}}
                }),
                true
            ))
        );
        Ok(())
    }
}

#[async_trait::async_trait]
impl GraphqlExecutor for GraphqlPlugin {
    async fn saved_template(
        &self,
        state: &AppState,
        user: &AuthUser,
        name: &str,
    ) -> ApiResult<JsonValue> {
        saved::template(state, user, name).await
    }

    async fn execute(
        &self,
        state: &AppState,
        user: &AuthUser,
        operation: JsonValue,
        validate_only: bool,
    ) -> ApiResult<JsonValue> {
        if user.is_guest() || user.uid().is_empty() {
            return Err(AppError::Unauthorized);
        }
        if serde_json::to_vec(&operation).map_err(internal)?.len() > MAX_BODY_BYTES {
            return Err(AppError::BadRequest(
                "GraphQL operation exceeds 64 KiB".into(),
            ));
        }
        let body: GraphqlRequest = serde_json::from_value(operation)
            .map_err(|_| AppError::BadRequest("Invalid GraphQL request".into()))?;
        let snapshot = state.require::<Registry>().snapshot();
        let schema = schema_for(state, user, &snapshot).await?;
        let mut caller = Caller::new(state.clone(), user.clone());
        caller.validate_only = validate_only;
        let incomplete = caller.incomplete.clone();
        // Workflow omits variables when they reference earlier outputs. Only the schema is known then.
        let schema_only = validate_only && body.variables.is_none();
        let mut request = body.request().data(caller);
        if schema_only {
            request = request.data(Preflight);
        }
        let response = schema.execute(request).await;
        if response.errors.iter().any(|error| {
            matches!(
                error.extensions.as_ref().and_then(|ext| ext.get("state")),
                Some(async_graphql::Value::String(state)) if state == "forbidden"
            )
        }) {
            return Err(AppError::Forbidden);
        }
        if !response.errors.is_empty() || incomplete.load(Ordering::Relaxed) {
            // Validation against the viewer's schema precedes resolution and has no field path.
            let invalid = !response.errors.is_empty()
                && response
                    .errors
                    .iter()
                    .all(|err| err.path.is_empty() && err.extensions.is_none());
            return Err(if validate_only || invalid {
                AppError::BadRequest("Operation unavailable in the current GraphQL schema".into())
            } else {
                AppError::BadGateway("A complete GraphQL result is required".into())
            });
        }
        if validate_only {
            return Ok(JsonValue::Bool(true));
        }
        serde_json::to_value(response).map_err(internal)
    }
}
