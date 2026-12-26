use axum::{
    extract::{Path, State as App},
    http::StatusCode,
    routing::{get, post},
};
use serde::Serialize;
use svod_kernel::{
    cache::Quotas,
    directory::Directory,
    domain::access::Role,
    jobs::{JobOutcome, JobPolicy, Submission, TrackedJobs, TrackedRun, TrackedStatus},
    storage::internal,
};
use uuid::Uuid;

use super::*;

const KIND: &str = "graphql.report";
const JOB_COST: usize = 1_000_000;

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct GraphqlReportJobSubmit {
    plan: JsonValue,
}

#[derive(Serialize, ToSchema)]
struct GraphqlReportJobReceipt {
    id: Uuid,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Work {
    plan: JsonValue,
    access: String,
}

#[derive(OpenApi)]
#[openapi(
    paths(submit, status),
    components(schemas(GraphqlReportJobSubmit, GraphqlReportJobReceipt, TrackedStatus))
)]
pub(crate) struct Api;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/graphql/report/jobs", post(submit))
        .route("/graphql/report/jobs/{id}", get(status))
        .layer(axum::middleware::map_response(
            |mut response: axum::response::Response| async move {
                response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    axum::http::HeaderValue::from_static("no-store"),
                );
                response
            },
        ))
}

fn queue(state: &AppState, user: &AuthUser) -> ApiResult<Arc<dyn TrackedJobs>> {
    if user.is_guest() || user.uid().is_empty() {
        return Err(AppError::Unauthorized);
    }
    state
        .get::<dyn TrackedJobs>()
        .ok_or_else(|| AppError::NotConfigured("GraphQL report queue is unavailable".into()))
}

fn graph_error(error: Error) -> AppError {
    match error
        .extensions
        .as_ref()
        .and_then(|extensions| extensions.get("retryAfter"))
    {
        Some(Value::Number(delay)) => AppError::RateLimited(delay.as_u64().unwrap_or(1) as u32),
        _ => AppError::BadRequest(error.message),
    }
}

#[utoipa::path(post, path = "/api/v1/graphql/report/jobs", tag = "GraphQL", operation_id = "submitGraphqlReport",
    request_body = GraphqlReportJobSubmit,
    responses((status = 202, body = GraphqlReportJobReceipt), (status = 400), (status = 401), (status = 403), (status = 429), (status = 503)))]
async fn submit(
    App(state): App<AppState>,
    CurrentUser(user): CurrentUser,
    Json(input): Json<GraphqlReportJobSubmit>,
) -> ApiResult<(StatusCode, Json<GraphqlReportJobReceipt>)> {
    let queue = queue(&state, &user)?;
    let registry = state.require::<Registry>();
    let snapshot = registry.snapshot();
    let access = registry.access_key(&state, &user, &snapshot).await?;
    let cache = state.get::<cache::Caches>();
    let plan = Plan::parse(input.plan.clone(), &user, cache.as_deref()).map_err(graph_error)?;
    let visible = visible_targets(&state, &user, &snapshot).await?;
    let mut caller = Caller::new(state.clone(), user.clone());
    caller.validate_only = true;
    Run::new(&caller, snapshot.revision, false, true)
        .report(&visible, &plan)
        .await
        .map_err(graph_error)?;
    let limits = state
        .require::<dyn Quotas>()
        .limits(&plan.source.pin.connection)
        .await?;
    let payload = serde_json::to_vec(&Work {
        plan: input.plan,
        access,
    })
    .map_err(internal)?;
    let id = queue
        .submit(Submission {
            kind: KIND,
            owner: user.uid().to_owned(),
            connection: plan.source.pin.connection.clone(),
            payload,
            interactive: false,
            policy: JobPolicy {
                capacity: limits.queue,
                max_attempts: limits.attempts,
                timeout_secs: limits.job_timeout_secs,
            },
        })
        .await?;
    Ok((StatusCode::ACCEPTED, Json(GraphqlReportJobReceipt { id })))
}

#[utoipa::path(get, path = "/api/v1/graphql/report/jobs/{id}", tag = "GraphQL", operation_id = "getGraphqlReportJob",
    params(("id" = Uuid, Path)),
    responses((status = 200, body = TrackedStatus), (status = 401), (status = 403), (status = 404), (status = 409), (status = 503)))]
async fn status(
    App(state): App<AppState>,
    CurrentUser(user): CurrentUser,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<TrackedStatus>> {
    let queue = queue(&state, &user)?;
    let payload = queue.tracked_input(id, user.uid()).await?;
    let work: Work = serde_json::from_slice(&payload).map_err(|_| AppError::NotFound)?;
    let registry = state.require::<Registry>();
    let snapshot = registry.snapshot();
    check_access(&registry, &state, &user, &snapshot, &work.access).await?;
    // History and integration permissions are checked again before returning the stored result.
    let cache = state.get::<cache::Caches>();
    let plan = Plan::parse(work.plan, &user, cache.as_deref()).map_err(graph_error)?;
    let visible = visible_targets(&state, &user, &snapshot).await?;
    let mut caller = Caller::new(state.clone(), user);
    caller.validate_only = true;
    Run::new(&caller, snapshot.revision, false, true)
        .report(&visible, &plan)
        .await
        .map_err(|_| AppError::Forbidden)?;
    let status = queue.tracked(id, caller.user.uid()).await?;
    check_access(&registry, &state, &caller.user, &snapshot, &work.access).await?;
    Ok(Json(status))
}

async fn check_access(
    registry: &Registry,
    state: &AppState,
    user: &AuthUser,
    snapshot: &Snapshot,
    expected: &str,
) -> ApiResult<()> {
    if registry.access_key(state, user, snapshot).await? != expected {
        return Err(AppError::Conflict(
            "Report dependencies or permissions changed".into(),
        ));
    }
    Ok(())
}

async fn run(state: &AppState, job: TrackedRun) -> ApiResult<JsonValue> {
    let actor = state
        .require::<dyn Directory>()
        .entry_by_uid(&job.owner)
        .await
        .filter(|entry| entry.uid == job.owner)
        .ok_or(AppError::Forbidden)?;
    let user = AuthUser {
        uid: actor.uid,
        sub: actor.username,
        name: actor.name,
        role: Role::new(actor.role),
        model: state.get(),
    };
    queue(state, &user)?;
    let work: Work = serde_json::from_slice(&job.payload).map_err(internal)?;
    let registry = state.require::<Registry>();
    let snapshot = registry.snapshot();
    check_access(&registry, state, &user, &snapshot, &work.access).await?;
    let cache = state.get::<cache::Caches>();
    let plan = Plan::parse(work.plan, &user, cache.as_deref()).map_err(graph_error)?;
    let visible = visible_targets(state, &user, &snapshot).await?;
    let caller = Caller::new(state.clone(), user);
    caller.cost.store(JOB_COST, Ordering::Relaxed);
    let result = Run::new(&caller, snapshot.revision, false, true)
        .report(&visible, &plan)
        .await
        .map_err(graph_error)?;
    check_access(&registry, state, &caller.user, &snapshot, &work.access).await?;
    Ok(result)
}

pub(crate) fn wire(state: &AppState) {
    let Some(queue) = state.get::<dyn TrackedJobs>() else {
        return;
    };
    let state = Arc::downgrade(state);
    queue.register_tracked(
        KIND,
        Arc::new(move |job| {
            let state = state.clone();
            Box::pin(async move {
                let Some(state) = state.upgrade() else {
                    return JobOutcome::Defer(1);
                };
                let attempts = job.attempts;
                match run(&state, job).await {
                    Ok(result) => JobOutcome::Complete(result),
                    Err(AppError::RateLimited(delay)) => JobOutcome::Defer(delay),
                    Err(
                        AppError::Internal(_)
                        | AppError::NotConfigured(_)
                        | AppError::BadGateway(_),
                    ) => JobOutcome::Retry {
                        delay_secs: 1u32 << attempts.clamp(0, 6),
                        error: "Report unavailable".into(),
                    },
                    Err(error) => JobOutcome::Fail(error.to_string()),
                }
            })
        }),
    );
}
