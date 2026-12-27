use std::{collections::HashMap, io::Write};

use serde_json::{Map, json};

use super::*;

pub(super) mod jobs;
pub(super) mod plan;

use plan::{Cursor, Options, Pin, Plan, RequestedRelation, invalid};
use svod_plugin_host::{SnapshotQuery, supports_snapshot_algebra};

const MAX_RAW_ROWS: usize = 10_000;
const DATASET_SYNC_ROWS: usize = 5_000;

pub(super) fn field(
    visible: Arc<[(SchemaTarget, Vec<usize>)]>,
    revision: u64,
    explain: bool,
) -> Field {
    let name = if explain { "explainReport" } else { "report" };
    Field::new(name, TypeRef::named("JSON"), move |ctx| {
        let visible = Arc::clone(&visible);
        FieldFuture::new(async move {
            let raw = serde_json::to_value(ctx.args.try_get("plan")?.as_value())
                .map_err(|error| invalid(error.to_string()))?;
            let caller = ctx.data::<Caller>()?;
            let cache = caller.state.get::<cache::Caches>();
            let plan = Plan::parse(raw, &caller.user, cache.as_deref())?;
            let visible = visible
                .iter()
                .map(|(target, indices)| Ok((target.resolve()?, indices.as_slice())))
                .collect::<async_graphql::Result<Vec<_>>>()?;
            let result = Run::new(caller, revision, explain, false)
                .report(&visible, &plan)
                .await?;
            Ok(Some(FieldValue::value(Value::from_json(result)?)))
        })
    })
    .argument(InputValue::new("plan", TypeRef::named_nn("JSON")))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Forbidden,
    Error,
    Stale,
    NotLoaded,
}

impl From<AppError> for State {
    fn from(error: AppError) -> Self {
        match error {
            AppError::Forbidden | AppError::Unauthorized => Self::Forbidden,
            AppError::NotFound | AppError::NotConfigured(_) => Self::NotLoaded,
            _ => Self::Error,
        }
    }
}

#[derive(serde::Serialize)]
struct Issue {
    state: State,
    path: Vec<JsonValue>,
}

struct Run<'a> {
    caller: &'a Caller,
    remaining: usize,
    issues: Vec<Issue>,
    permissions: Option<PermissionSet>,
    revision: u64,
    explain: bool,
    background: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Slot {
    target: usize,
    query: usize,
    options: Options,
}

#[derive(Clone, Copy)]
struct Bound<'a> {
    target: &'a Target,
    query: &'a Query,
    slot: Slot,
}

fn find<'a>(
    visible: &'a [(Target, impl AsRef<[usize]>)],
    pin: &Pin,
    options: Options,
) -> Option<Bound<'a>> {
    let (index, (target, allowed)) = visible
        .iter()
        .enumerate()
        .find(|(_, (target, _))| target.id() == pin.connection)?;
    let query = allowed
        .as_ref()
        .iter()
        .copied()
        .find(|&index| pin.matches(&target.queries()[index]))?;
    Some(Bound {
        target,
        query: &target.queries()[query],
        slot: Slot {
            target: index,
            query,
            options,
        },
    })
}

impl<'a> Run<'a> {
    fn new(caller: &'a Caller, revision: u64, explain: bool, background: bool) -> Self {
        Self {
            caller,
            remaining: MAX_RAW_ROWS,
            issues: Vec::new(),
            permissions: None,
            revision,
            explain,
            background,
        }
    }

    async fn unavailable(&mut self, pin: &Pin) -> State {
        let snapshot = self
            .caller
            .state
            .get::<Registry>()
            .map(|registry| registry.snapshot());
        let sources = self.caller.state.get::<GraphqlSourcesPlugin>();
        if self.permissions.is_none() {
            match PermissionSet::load(&self.caller.state, &self.caller.user).await {
                Ok(permissions) => self.permissions = Some(permissions),
                Err(error) => return error.into(),
            }
        }
        let Some(permissions) = &self.permissions else {
            return State::Error;
        };
        if !permissions.allows(QUERY_ACTION, &pin.connection) {
            return State::Forbidden;
        }
        let queries = if let Some(connection) = snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.connections.get(&pin.connection))
        {
            connection.queries.as_slice()
        } else if let Some(source) = sources.as_ref().and_then(|sources| {
            sources
                .0
                .iter()
                .find(|source| source.id() == pin.connection)
        }) {
            source.queries()
        } else {
            return State::NotLoaded;
        };
        let denied = queries
            .iter()
            .any(|query| !permissions.allows_all(&query.required_permissions, &pin.connection));
        // Missing and denied variants on a restricted connection must look alike.
        if denied {
            State::Forbidden
        } else {
            State::NotLoaded
        }
    }

    fn issue(&mut self, state: State, location: impl IntoIterator<Item = JsonValue>) {
        self.caller.cacheable.store(false, Ordering::Relaxed);
        self.caller.incomplete.store(true, Ordering::Relaxed);
        let path = std::iter::once(json!("source")).chain(location).collect();
        self.issues.push(Issue { state, path });
    }

    fn algebra<T>(
        &self,
        f: impl FnOnce(&mut usize) -> Result<T, String>,
    ) -> async_graphql::Result<T> {
        let available = self.caller.cost.load(Ordering::Relaxed);
        let mut budget = available;
        let result = f(&mut budget);
        self.caller.charge(available - budget)?;
        result.map_err(algebra_error)
    }

    async fn report(
        mut self,
        visible: &[(Target, impl AsRef<[usize]> + Sync)],
        plan: &Plan,
    ) -> async_graphql::Result<JsonValue> {
        if self.explain
            || plan.source.options.sample.is_some()
            || plan
                .relations
                .values()
                .any(|relation| relation.options.sample.is_some())
        {
            self.caller.cacheable.store(false, Ordering::Relaxed);
        }
        self.caller.charge(plan.validation_cost)?;
        let source = &plan.source;
        let Some(bound) = find(visible, &source.pin, source.options) else {
            if self.explain || self.caller.validate_only {
                return Err(invalid("report source is unavailable"));
            }
            let state = self.unavailable(&source.pin).await;
            self.issue(state, []);
            return Ok(envelope(Vec::new(), self.issues, None));
        };
        bound.check_args(&source.args, &BTreeMap::new())?;
        let mut relations = Vec::with_capacity(plan.relations.len());
        for (alias, request) in &plan.relations {
            if bound
                .row_fields()
                .is_some_and(|fields| fields.contains_key(alias))
            {
                return Err(invalid(format!(
                    "relation {alias} collides with a source field"
                )));
            }
            let relation = request.resolve(alias, bound.query)?;
            let target = find(visible, &relation.pin, request.options);
            let target = match target {
                Some(target) => {
                    if relation
                        .declared
                        .is_some_and(|declared| !declared.matches_target(bound.query, target.query))
                    {
                        return Err(invalid(format!(
                            "registry relation {alias} does not match the query contract"
                        )));
                    }
                    target.target.note_cache_scope(self.caller);
                    target.check_args(&request.args, &relation.keys)?;
                    Ok(target)
                }
                None => Err(self.unavailable(&relation.pin).await),
            };
            relations.push((alias, request, relation.keys, target));
        }
        let dataset = source.options.page && bound.dataset().is_some();
        let pushdown = dataset
            && !matches!(plan.after, Some(Cursor::Memory { .. }))
            && source.options.sample.is_none()
            && relations.is_empty()
            && supports_snapshot_algebra(&plan.algebra);
        if matches!(plan.after, Some(Cursor::Snapshot { .. })) && !pushdown {
            return Err(invalid("report cursor requires PostgreSQL"));
        }
        if self.explain || self.caller.validate_only {
            bound.authorize(self.caller).await?;
            for (_, _, _, relation) in &relations {
                relation
                    .as_ref()
                    .map_err(|_| invalid("report relation is unavailable"))?
                    .authorize(self.caller)
                    .await?;
            }
            if self.explain {
                if let Some(registry) = self.caller.state.get::<Registry>() {
                    let snapshot = registry.snapshot();
                    snapshot.check_revision(self.revision).map_err(call_error)?;
                    registry
                        .access_key(&self.caller.state, &self.caller.user, &snapshot)
                        .await
                        .map_err(call_error)?;
                }
                let estimate = if pushdown && let Some(connection) = bound.dataset() {
                    reserve_call(&self.caller.calls)?;
                    connection
                        .explain_published_snapshot(
                            &self.caller.state,
                            &self.caller.user,
                            bound.query,
                            &JsonValue::Object(source.args.clone()),
                            &SnapshotQuery {
                                algebra: plan.algebra.clone(),
                                after: plan.snapshot_after(self.revision)?,
                                limit: plan.first as u32,
                            },
                        )
                        .await
                        .map_err(call_error)?
                } else {
                    None
                };
                let pushdown = estimate.is_some();
                let historical = source.options.sample.is_some();
                let strategy = if pushdown {
                    "postgres"
                } else if historical {
                    "history"
                } else if dataset {
                    "postgres_residual"
                } else {
                    "integration"
                };
                let mut sources = vec![bound.describe("source", strategy)];
                let mut cacheable = !historical
                    && (bound.target.result_cache_safe()
                        || (pushdown
                            && plan.after.is_none()
                            && !source.args.contains_key("snapshot")));
                for (alias, request, _, relation) in &relations {
                    let relation = relation
                        .as_ref()
                        .map_err(|_| invalid("report relation is unavailable"))?;
                    let history = request.options.sample.is_some();
                    sources.push(
                        relation.describe(alias, if history { "history" } else { "integration" }),
                    );
                    cacheable &= !history && relation.target.result_cache_safe();
                }
                let external_calls = if relations.is_empty() && (historical || pushdown) {
                    Some(0)
                } else if relations.is_empty()
                    && !source.options.page
                    && matches!(bound.target, Target::Dynamic(_))
                {
                    Some(1)
                } else {
                    None
                };
                return Ok(json!({
                    "strategy": strategy,
                    "pagination": if pushdown { "keyset" } else { "bounded" },
                    "first": plan.first,
                    "relations": relations.len(),
                    "estimatedRows": estimate.as_ref().map(|plan| plan.output_rows),
                    "estimatedMemoryBytes": estimate.as_ref().map(|plan| plan.output_bytes),
                    "memoryScope": "estimated result tuples, excluding database work buffers",
                    "plannerCost": estimate.as_ref().map(|plan| plan.planner_cost),
                    "estimatedExternalCalls": external_calls,
                    "estimatesAreUpperBounds": false,
                    "cacheable": cacheable,
                    "cacheRequiresComplete": true,
                    "sources": sources,
                    "backgroundRecommended": !relations.is_empty() || (source.options.page && !pushdown) || plan.grouped(),
                    "allowsStale": source.options.allow_stale || source.options.fallback_to_latest,
                    "fallback": if pushdown {
                        Some("unsupported field types or source filters use bounded evaluation")
                    } else if dataset && !historical {
                        Some("unsupported plans evaluate locally; unsupported source filters read through the integration")
                    } else {
                        None
                    },
                    "maxInputRows": if pushdown { None } else if dataset { Some(DATASET_SYNC_ROWS) } else { Some(MAX_RAW_ROWS) }
                }));
            }
            return Ok(envelope(Vec::new(), Vec::new(), None));
        }
        if pushdown && let Some(connection) = bound.dataset() {
            reserve_call(&self.caller.calls)?;
            let query = SnapshotQuery {
                algebra: plan.algebra.clone(),
                after: plan.snapshot_after(self.revision)?,
                limit: plan.first as u32,
            };
            match connection
                .query_published_snapshot(
                    &self.caller.state,
                    &self.caller.user,
                    bound.query,
                    &JsonValue::Object(source.args.clone()),
                    &query,
                )
                .await
            {
                Ok(Some(page)) => {
                    self.raw(&page.rows)?;
                    let next = page
                        .next
                        .as_ref()
                        .map(|cursor| plan.snapshot_next(self.revision, cursor))
                        .transpose()?;
                    if next.is_some() || plan.after.is_some() {
                        self.caller.incomplete.store(true, Ordering::Relaxed);
                    } else if source.args.contains_key("snapshot") {
                        self.caller.cacheable.store(false, Ordering::Relaxed);
                    } else if let Some(heads) = &self.caller.dataset_heads {
                        let mut heads = heads
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if heads
                            .insert(connection.id.clone(), page.snapshot)
                            .is_some_and(|id| id != page.snapshot)
                        {
                            self.caller.cacheable.store(false, Ordering::Relaxed);
                        }
                    }
                    let mut result = envelope(page.rows, self.issues, next);
                    result["snapshot"] = json!(page.snapshot);
                    result["definitionVersion"] = json!(page.definition_version);
                    return Ok(result);
                }
                Ok(None) if !matches!(plan.after, Some(Cursor::Snapshot { .. })) => {}
                Ok(None) => return Err(invalid("report cursor is not supported by this snapshot")),
                Err(error @ AppError::BadRequest(_)) => return Err(call_error(error)),
                Err(error) => {
                    let state = self.failure(error)?;
                    self.issue(state, []);
                    return Ok(envelope(Vec::new(), self.issues, None));
                }
            }
        }
        bound.target.note_cache_scope(self.caller);
        if dataset && !self.background {
            self.remaining = DATASET_SYNC_ROWS;
        }
        let args = JsonValue::Object(source.args.clone());
        let reply = if dataset && source.options.sample.is_none() {
            self.dataset_input(bound, &args).await?
        } else {
            None
        };
        let reply = match reply {
            Some(reply) => Some(reply),
            None => self.fetch(bound, vec![args]).await?.pop(),
        };
        let mut rows = match reply {
            Some(Ok(Loaded { rows, stale })) => {
                if stale {
                    self.issue(State::Stale, []);
                }
                rows
            }
            Some(Err(state)) => {
                self.issue(state, []);
                return Ok(envelope(Vec::new(), self.issues, None));
            }
            None => return Err(Error::new("Report source did not return a result")),
        };
        self.caller
            .charge(rows.len().saturating_mul(relations.len()))?;
        let mut groups = BTreeMap::<_, (Bound<'_>, Keys<(usize, &str)>)>::new();
        for (alias, request, keys, target) in relations {
            if rows.iter().any(|row| row.get(alias).is_some()) {
                return Err(invalid(format!(
                    "relation {alias} collides with a source field"
                )));
            }
            let target = match target {
                Ok(target) => target,
                Err(state) => {
                    if rows.is_empty() {
                        self.issue(state, [json!(alias)]);
                    }
                    for index in 0..rows.len() {
                        self.issue(state, [json!(index), json!(alias)]);
                    }
                    continue;
                }
            };
            let (_, group) = groups
                .entry(target.slot)
                .or_insert_with(|| (target, Keys::default()));
            for (index, row) in rows.iter().enumerate() {
                match linked_args(request, &keys, row, target.query) {
                    Ok(args) => {
                        self.caller.charge(weight(&args)?)?;
                        group.insert(args, (index, alias));
                    }
                    Err(state) => self.issue(state, [json!(index), json!(alias)]),
                }
            }
        }
        for (_, (target, group)) in groups {
            for (load, users) in self
                .fetch(target, group.args)
                .await?
                .into_iter()
                .zip(group.users)
            {
                match load {
                    Ok(Loaded {
                        rows: related,
                        stale,
                    }) => {
                        if stale {
                            for (index, alias) in &users {
                                self.issue(State::Stale, [json!(index), json!(alias)]);
                            }
                            // A failed live lookup cannot prove an EXISTS/NOT EXISTS predicate.
                            if target.slot.options.fallback_to_latest
                                && (plan.algebra.get("filter").is_some() || plan.grouped())
                            {
                                continue;
                            }
                        }
                        let (last, copies) = users
                            .split_last()
                            .ok_or_else(|| Error::new("Missing report relation consumers"))?;
                        if !copies.is_empty() {
                            self.caller
                                .charge(weight(&related)?.saturating_mul(copies.len()))?;
                        }
                        for &(index, alias) in copies {
                            set_relation(&mut rows[index], alias, related.clone())?;
                        }
                        set_relation(&mut rows[last.0], last.1, related)?;
                    }
                    Err(state) => {
                        for (index, alias) in users {
                            self.issue(state, [json!(index), json!(alias)]);
                        }
                    }
                }
            }
        }
        if plan.after.is_some() && !self.issues.is_empty() {
            return Ok(envelope(Vec::new(), self.issues, None));
        }
        let mut rows = if self.background {
            let algebra = plan.algebra.clone();
            let available = self.caller.cost.load(Ordering::Relaxed);
            let (result, spent) = tokio::task::spawn_blocking(move || {
                let mut budget = available;
                let result = svod_relational::select(rows, &algebra, &mut budget);
                (result, available - budget)
            })
            .await
            .map_err(|_| Error::new("Report execution failed"))?;
            self.caller.charge(spent)?;
            result.map_err(algebra_error)?
        } else {
            self.algebra(|budget| svod_relational::select(rows, &plan.algebra, budget))?
        };
        // Unavailable relation paths remain missing during evaluation (not explicit JSON nulls).
        if !self.issues.is_empty() && !plan.grouped() {
            self.caller
                .charge(rows.len().saturating_mul(plan.relations.len()))?;
            for row in &mut rows {
                if let Some(row) = row.as_object_mut() {
                    for alias in plan.relations.keys() {
                        if !row.contains_key(alias) {
                            row.insert(alias.clone(), JsonValue::Null);
                        }
                    }
                }
            }
        }
        let (rows, next) = plan.paginate(rows, self.issues.is_empty())?;
        if next.is_some() || plan.after.is_some() {
            self.caller.incomplete.store(true, Ordering::Relaxed);
        }
        Ok(envelope(rows, self.issues, next))
    }

    async fn dataset_input(
        &mut self,
        bound: Bound<'_>,
        args: &JsonValue,
    ) -> async_graphql::Result<Option<Load>> {
        let Some(connection) = bound.dataset() else {
            return Ok(None);
        };
        let mut query = SnapshotQuery {
            algebra: json!({}),
            after: None,
            limit: 0,
        };
        let mut rows = Vec::new();
        loop {
            query.limit = self.remaining.saturating_add(1).min(512) as u32;
            reserve_call(&self.caller.calls)?;
            match connection
                .query_published_snapshot(
                    &self.caller.state,
                    &self.caller.user,
                    bound.query,
                    args,
                    &query,
                )
                .await
            {
                Ok(Some(page)) => {
                    self.raw(&page.rows)?;
                    rows.extend(page.rows);
                    let Some(next) = page.next else {
                        return Ok(Some(Ok(Loaded::fresh(rows))));
                    };
                    query.after = Some(next);
                }
                Ok(None) if query.after.is_none() => return Ok(None),
                Ok(None) => return Ok(Some(Err(State::Error))),
                Err(error @ AppError::BadRequest(_)) => return Err(call_error(error)),
                Err(error) => return Ok(Some(Err(self.failure(error)?))),
            }
        }
    }

    fn failure(&self, error: AppError) -> async_graphql::Result<State> {
        if self.background
            && matches!(
                error,
                AppError::RateLimited(_) | AppError::UpstreamRateLimited(_)
            )
        {
            return Err(call_error(error));
        }
        Ok(error.into())
    }

    fn raw(&mut self, rows: &[JsonValue]) -> async_graphql::Result<()> {
        self.remaining = self
            .remaining
            .checked_sub(rows.len())
            .ok_or_else(cost_limit)?;
        self.caller
            .charge(rows.len().saturating_add(weight(&rows)?))
    }

    async fn fetch(
        &mut self,
        bound: Bound<'_>,
        args: Vec<JsonValue>,
    ) -> async_graphql::Result<Vec<Load>> {
        let options = bound.slot.options;
        let limit = if options.sample.is_some() {
            1
        } else {
            bound.target.batch_size()
        };
        if !options.page {
            let mut replies = Vec::with_capacity(args.len());
            for chunk in args.chunks(limit) {
                replies.extend(self.load(bound, chunk).await?);
            }
            return Ok(replies);
        }

        let mut pages: Vec<_> = args
            .into_iter()
            .map(Page::new)
            .collect::<async_graphql::Result<_>>()?;
        let mut pending: Vec<_> = (0..pages.len()).collect();
        while !pending.is_empty() {
            let mut wave = Keys::default();
            for index in pending.drain(..) {
                wave.insert(JsonValue::Object(pages[index].args.clone()), index);
            }
            for (chunk, users) in wave.args.chunks(limit).zip(wave.users.chunks(limit)) {
                for (reply, users) in self.load(bound, chunk).await?.into_iter().zip(users) {
                    let page = reply.and_then(unfold);
                    if let Ok((loaded, _)) = &page {
                        self.raw(&loaded.rows)?;
                        self.caller
                            .charge(weight(&loaded.rows)?.saturating_mul(users.len() - 1))?;
                    }
                    let (last, copies) = users
                        .split_last()
                        .ok_or_else(|| Error::new("Missing report page consumers"))?;
                    for &index in copies {
                        if pages[index].accept(page.clone()) {
                            pending.push(index);
                        }
                    }
                    if pages[*last].accept(page) {
                        pending.push(*last);
                    }
                }
            }
        }
        Ok(pages.into_iter().map(|page| page.rows).collect())
    }

    async fn load(
        &mut self,
        bound: Bound<'_>,
        args: &[JsonValue],
    ) -> async_graphql::Result<Vec<Load>> {
        reserve_call(&self.caller.calls)?;
        if let Some(sample) = bound.slot.options.sample {
            let [args] = args else {
                return Err(Error::new("Invalid report history batch"));
            };
            let result = historical(
                self.caller,
                bound.target,
                bound.query,
                args,
                sample,
                bound.slot.options.max_age,
            )
            .await;
            let reply = match result {
                Err(error) => Err(self.failure(error)?),
                result => accepted_history(result, bound.slot.options.allow_stale),
            };
            if let Ok(loaded) = &reply {
                self.raw(&loaded.rows)?;
            }
            return Ok(vec![reply]);
        }
        let replies = match bound
            .target
            .call_batch(self.caller, bound.query, args)
            .await
        {
            Ok(rows) if rows.len() == args.len() => rows,
            Ok(_) => return Ok(vec![Err(State::Error); args.len()]),
            Err(error) => {
                let fallback = bound.slot.options.fallback_to_latest && can_use_history(&error);
                let state = self.failure(error)?;
                if !fallback {
                    return Ok(vec![Err(state); args.len()]);
                }
                let mut results = Vec::with_capacity(args.len());
                for input in args {
                    results.push(self.last_snapshot(bound, input, state).await?);
                }
                return Ok(results);
            }
        };
        let mut results = Vec::with_capacity(args.len());
        for (reply, input) in replies.into_iter().zip(args) {
            results.push(match reply {
                Ok(rows) => {
                    self.raw(&rows)?;
                    Ok(Loaded::fresh(rows))
                }
                Err(error) if bound.slot.options.fallback_to_latest && can_use_history(&error) => {
                    let state = self.failure(error)?;
                    self.last_snapshot(bound, input, state).await?
                }
                Err(error) => Err(self.failure(error)?),
            });
        }
        Ok(results)
    }

    async fn last_snapshot(
        &mut self,
        bound: Bound<'_>,
        args: &JsonValue,
        failure: State,
    ) -> async_graphql::Result<Load> {
        reserve_call(&self.caller.calls)?;
        match historical(self.caller, bound.target, bound.query, args, 0, None).await {
            Ok(Some((rows, _))) => {
                self.raw(&rows)?;
                Ok(Ok(Loaded { rows, stale: true }))
            }
            Err(AppError::Forbidden | AppError::Unauthorized) => Ok(Err(State::Forbidden)),
            _ => Ok(Err(failure)),
        }
    }
}

fn can_use_history(error: &AppError) -> bool {
    matches!(
        error,
        AppError::NotConfigured(_) | AppError::BadGateway(_) | AppError::UpstreamRateLimited(_)
    )
}

fn algebra_error(message: String) -> Error {
    if message == "relational budget exhausted" {
        cost_limit()
    } else {
        invalid(message)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Loaded {
    rows: Vec<JsonValue>,
    stale: bool,
}

impl Loaded {
    fn fresh(rows: Vec<JsonValue>) -> Self {
        Self { rows, stale: false }
    }
}

type Load = Result<Loaded, State>;

fn accepted_history(result: ApiResult<Option<(Vec<JsonValue>, bool)>>, allow_stale: bool) -> Load {
    match result {
        Ok(Some((_, true))) if !allow_stale => Err(State::Stale),
        Ok(Some((rows, stale))) => Ok(Loaded { rows, stale }),
        Ok(None) => Err(State::NotLoaded),
        Err(error) => Err(error.into()),
    }
}

struct Keys<T> {
    index: HashMap<JsonValue, usize>,
    args: Vec<JsonValue>,
    users: Vec<Vec<T>>,
}

impl<T> Default for Keys<T> {
    fn default() -> Self {
        Self {
            index: HashMap::new(),
            args: Vec::new(),
            users: Vec::new(),
        }
    }
}

impl<T> Keys<T> {
    fn insert(&mut self, args: JsonValue, user: T) {
        if let Some(&index) = self.index.get(&args) {
            self.users[index].push(user);
        } else {
            self.index.insert(args.clone(), self.args.len());
            self.args.push(args);
            self.users.push(vec![user]);
        }
    }
}

impl Bound<'_> {
    fn describe(&self, alias: &str, strategy: &str) -> JsonValue {
        json!({
            "alias": alias,
            "connection": self.target.id(),
            "name": self.query.name,
            "variant": self.query.variant,
            "version": self.query.version,
            "strategy": strategy,
        })
    }

    fn dataset(&self) -> Option<&Connection> {
        match self.target {
            Target::Dynamic(connection) if connection.supports_graph_dataset(self.query) => {
                Some(connection)
            }
            _ => None,
        }
    }

    async fn authorize(&self, caller: &Caller) -> async_graphql::Result<()> {
        let state = &caller.state;
        let user = &caller.user;
        match self.target {
            Target::Dynamic(connection) => {
                if self.slot.options.sample.is_some() {
                    execution::authorize_history(caller, connection, self.query)
                        .await
                        .map_err(call_error)?;
                } else {
                    connection
                        .authorize_query(state, user, self.query)
                        .await
                        .map_err(call_error)?;
                }
                Ok(())
            }
            Target::Static(source) => {
                if self.slot.options.sample.is_some() || self.slot.options.fallback_to_latest {
                    return Err(invalid("history is unavailable"));
                }
                Registry::authorize_query_scope(state, user, source.id())
                    .await
                    .map_err(call_error)?;
                authorize_all(state, user, source.id(), &self.query.required_permissions)
                    .await
                    .map_err(call_error)
            }
        }
    }

    fn row_fields(&self) -> Option<&BTreeMap<String, Scalar>> {
        if !self.slot.options.page {
            return Some(&self.query.fields);
        }
        match self.query.fields.get("items") {
            Some(Scalar::List(item)) => match item.as_ref() {
                Scalar::Object(fields) => Some(fields),
                _ => None,
            },
            _ => None,
        }
    }

    fn check_args(
        &self,
        args: &Map<String, JsonValue>,
        keys: &BTreeMap<String, String>,
    ) -> async_graphql::Result<()> {
        if self.slot.options.page {
            let string = |inner: &Scalar| matches!(inner, Scalar::String);
            let query = self.query;
            let cursor = match query.inputs.get("cursor") {
                Some(Scalar::Optional(inner)) => match inner.as_ref() {
                    Scalar::Nullable(inner) => string(inner),
                    inner => string(inner),
                },
                _ => false,
            };
            if !matches!(query.fields.get("items"), Some(Scalar::List(_)))
                || !matches!(query.fields.get("next"), Some(Scalar::Nullable(inner)) if string(inner))
                || !cursor
                || args.contains_key("cursor")
                || keys.contains_key("cursor")
            {
                return Err(invalid(
                    "page requires items, nullable string next, optional string cursor, and no initial cursor",
                ));
            }
        }
        for name in keys.keys() {
            if args.contains_key(name) || !self.query.inputs.contains_key(name) {
                return Err(invalid(format!("invalid mapped relation argument {name}")));
            }
        }
        let mut partial;
        let contract = if keys.is_empty() {
            self.query
        } else {
            partial = self.query.clone();
            partial.inputs.retain(|name, _| !keys.contains_key(name));
            &partial
        };
        contract
            .validate_args(&JsonValue::Object(args.clone()))
            .map_err(|_| invalid("arguments do not match the query contract"))
    }
}

fn linked_args(
    request: &RequestedRelation,
    keys: &BTreeMap<String, String>,
    row: &JsonValue,
    query: &Query,
) -> Result<JsonValue, State> {
    let mut args = request.args.clone();
    for (input, path) in keys {
        let value = path
            .split('.')
            .try_fold(row, |value, segment| value.get(segment))
            .filter(|value| !value.is_null())
            .ok_or(State::NotLoaded)?;
        args.insert(input.clone(), value.clone());
    }
    let args = JsonValue::Object(args);
    query.validate_args(&args).map_err(|_| State::Error)?;
    Ok(args)
}

fn set_relation(
    row: &mut JsonValue,
    alias: &str,
    related: Vec<JsonValue>,
) -> async_graphql::Result<()> {
    let row = row
        .as_object_mut()
        .ok_or_else(|| Error::new("Invalid report row"))?;
    row.insert(alias.to_owned(), JsonValue::Array(related));
    Ok(())
}

struct Page {
    args: Map<String, JsonValue>,
    cursors: HashSet<String>,
    rows: Load,
}

impl Page {
    fn new(args: JsonValue) -> async_graphql::Result<Self> {
        let JsonValue::Object(args) = args else {
            return Err(Error::new("Invalid report page arguments"));
        };
        Ok(Self {
            args,
            cursors: HashSet::new(),
            rows: Ok(Loaded::default()),
        })
    }

    fn accept(&mut self, page: Result<(Loaded, Option<String>), State>) -> bool {
        match page {
            Ok((rows, next)) => {
                if let Some(next) = &next {
                    if !self.cursors.insert(next.clone()) {
                        self.rows = Err(State::Error);
                        return false;
                    }
                    self.args
                        .insert("cursor".to_owned(), JsonValue::String(next.clone()));
                }
                if let Ok(accumulated) = &mut self.rows {
                    accumulated.rows.extend(rows.rows);
                    accumulated.stale |= rows.stale;
                }
                next.is_some()
            }
            Err(state) => {
                self.rows = Err(state);
                false
            }
        }
    }
}

fn unfold(Loaded { mut rows, stale }: Loaded) -> Result<(Loaded, Option<String>), State> {
    if rows.len() != 1 {
        return Err(State::Error);
    }
    let Some(JsonValue::Object(mut page)) = rows.pop() else {
        return Err(State::Error);
    };
    let Some(JsonValue::Array(items)) = page.remove("items") else {
        return Err(State::Error);
    };
    if !items.iter().all(JsonValue::is_object) {
        return Err(State::Error);
    }
    let next = match page.remove("next") {
        Some(JsonValue::String(value)) if !value.is_empty() => Some(value),
        Some(JsonValue::Null) => None,
        _ => return Err(State::Error),
    };
    Ok((Loaded { rows: items, stale }, next))
}

fn cost_limit() -> Error {
    Error::new("Operation exceeds the report cost limit").extend_with(|_, ext| {
        ext.set("code", "COST_LIMIT");
        ext.set("jobSubmission", "/api/v1/graphql/report/jobs");
    })
}

fn weight(value: &impl serde::Serialize) -> async_graphql::Result<usize> {
    struct Counter(usize);
    impl Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            if self.0 > 12_800_000 {
                return Err(std::io::Error::other("report cost limit"));
            }
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Counter(0);
    serde_json::to_writer(&mut count, value).map_err(|_| cost_limit())?;
    Ok(count.0.div_ceil(128))
}

fn envelope(rows: Vec<JsonValue>, issues: Vec<Issue>, next: Option<String>) -> JsonValue {
    JsonValue::Object(Map::from_iter([
        ("rows".to_owned(), JsonValue::Array(rows)),
        ("issues".to_owned(), json!(issues)),
        (
            "next".to_owned(),
            next.map_or(JsonValue::Null, JsonValue::String),
        ),
    ]))
}

#[cfg(test)]
mod tests;
