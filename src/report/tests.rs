use std::sync::Mutex;

use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use svod_kernel::{
    domain::access::Role,
    plugin::Permission,
    storage::{PgPool, Storage},
};

use super::*;

struct Catalog {
    queries: Vec<Query>,
    batches: Mutex<Vec<(String, Vec<JsonValue>)>>,
}

#[async_trait::async_trait]
impl StaticQuerySource for Catalog {
    fn id(&self) -> &str {
        "catalog"
    }
    fn queries(&self) -> &[Query] {
        &self.queries
    }

    async fn load(
        &self,
        _: &AuthUser,
        query: &Query,
        args: &[JsonValue],
    ) -> ApiResult<Vec<ApiResult<Vec<JsonValue>>>> {
        self.batches
            .lock()
            .map_err(|error| AppError::Internal(error.to_string()))?
            .push((query.name.clone(), args.to_vec()));
        Ok(args
            .iter()
            .map(|args| {
                match (
                    query.name.as_str(),
                    args["id"].as_i64(),
                    args["cursor"].as_str(),
                ) {
                    ("packages", _, _) => Ok(vec![
                        json!({"id":1,"package":"one"}),
                        json!({"id":2,"package":"two"}),
                        json!({"id":3,"package":"three"}),
                        json!({"id":4,"package":"four"}),
                        json!({"id":5,"package":"five"}),
                        json!({"id":6,"package":"six"}),
                        json!({"id":1,"package":"one_duplicate_key"}),
                    ]),
                    ("static_analysis", Some(6), _) => Ok(Vec::new()),
                    ("static_analysis", _, _) => Ok(vec![json!({"available":true})]),
                    ("fuzz", Some(1), None) => Ok(vec![json!({"items":[],"next":"complete"})]),
                    ("fuzz", Some(3), None) => {
                        Ok(vec![json!({"items":[{"finding":true}],"next":"broken"})])
                    }
                    ("fuzz", Some(3), Some("broken")) => {
                        Err(AppError::BadGateway("provider detail".into()))
                    }
                    ("fuzz", Some(4), _) => Err(AppError::NotFound),
                    ("fuzz", Some(5), _) => Err(AppError::Forbidden),
                    ("fuzz", Some(2), _) => {
                        Ok(vec![json!({"items":[{"finding":true}],"next":null})])
                    }
                    ("fuzz", _, _) => Ok(vec![json!({"items":[],"next":null})]),
                    _ => Err(AppError::NotFound),
                }
            })
            .collect())
    }
}

fn actor(uid: &str) -> AuthUser {
    AuthUser {
        uid: uid.to_owned(),
        sub: uid.to_owned(),
        name: uid.to_owned(),
        role: Role::new("admin"),
        model: Some(Arc::new(svod_plugin_rbac::role_model())),
    }
}

#[tokio::test]
async fn report_variables_join_batches_without_turning_unknown_into_no_fuzzing()
-> Result<(), Box<dyn std::error::Error>> {
    let source = Arc::new(Catalog {
        queries: serde_json::from_value(json!([
            {"name":"packages","variant":"rows","version":1,"fields":{"id":"int","package":"string"},
              "relations":{"static_analysis":{"connection":"catalog","name":"static_analysis","variant":"rows","version":1,"keys":{"id":"id"}}}},
            {"name":"static_analysis","variant":"rows","version":1,"inputs":{"id":"int"},"fields":{"available":"boolean"}},
            {"name":"fuzz","variant":"rows","version":1,"inputs":{"id":"int","cursor":{"optional":"string"}},
             "fields":{"items":{"list":{"object":{"finding":"boolean"}}},"next":{"nullable":"string"}}}
        ]))?,
        batches: Mutex::default(),
    });
    let mut platform = Platform::new();
    const QUERY_PERMISSIONS: &[Permission] = &[Permission::new(QUERY_ACTION, "Execute queries")];
    platform.provide(Arc::new(StaticPermissions::new([(
        "plugin-host",
        QUERY_PERMISSIONS,
    )])?));
    let pool = PgPool::builder(AsyncDieselConnectionManager::new(""))
        .max_size(1)
        .build()?;
    platform.provide(Arc::new(Storage::Postgres(pool)));
    svod_plugin_rbac::RbacPlugin::core()
        .provide_ports(&mut platform)
        .await?;
    GraphqlSourcesPlugin::new(vec![source.clone()])?
        .provide_ports(&mut platform)
        .await?;
    let state: AppState = Arc::new(platform);
    let user = actor("alice");
    let schema = schema_for(&state, &user, &Snapshot::default()).await?;
    let mut plan = json!({
        "source":{"connection":"catalog","name":"packages","variant":"rows","version":1},
        "relations":{
            "static_analysis":true,
            "same_static":{"relation":"static_analysis"},
            "fuzz":{"connection":"catalog","name":"fuzz","variant":"rows","version":1,"keys":{"id":"source.id"},"page":true}
        },
        "filter":{"and":[{"exists":"static_analysis"},{"notExists":"fuzz"}]},
        "orderBy":[{"field":"package"}]
    });
    let caller = Caller::new(Arc::clone(&state), user.clone());
    let cacheable = Arc::clone(&caller.cacheable);
    let incomplete = Arc::clone(&caller.incomplete);
    let request = |plan| {
        Request::new("query Analyze($p: JSON!) { report(plan: $p) }")
            .variables(Variables::from_json(json!({"p":plan})))
    };
    let explain = |plan| {
        Request::new("query Analyze($p: JSON!) { explainReport(plan: $p) }")
            .variables(Variables::from_json(json!({"p":plan})))
    };
    let explanation = schema
        .execute(explain(plan.clone()).data(Caller::new(state.clone(), user.clone())))
        .await;
    assert!(explanation.errors.is_empty(), "{:?}", explanation.errors);
    let explanation = explanation.data.into_json()?;
    assert_eq!(explanation["explainReport"]["strategy"], "integration");
    assert_eq!(explanation["explainReport"]["relations"], 3);
    assert_eq!(explanation["explainReport"]["backgroundRecommended"], true);
    let mut invisible = plan.clone();
    invisible["relations"]["fuzz"]["connection"] = json!("forbidden_source");
    let denied = schema
        .execute(explain(invisible).data(Caller::new(state.clone(), user.clone())))
        .await;
    assert_eq!(denied.errors.len(), 1);
    assert!(!denied.errors[0].message.contains("forbidden_source"));
    assert!(
        source
            .batches
            .lock()
            .map_err(|error| error.to_string())?
            .is_empty()
    );
    let mut preflight = Caller::new(state.clone(), user.clone());
    preflight.validate_only = true;
    let checked = schema.execute(request(plan.clone()).data(preflight)).await;
    assert!(checked.errors.is_empty(), "{:?}", checked.errors);
    let mut invalid_plan = plan.clone();
    invalid_plan["relations"]["fuzz"]["version"] = json!(2);
    let mut preflight = Caller::new(state.clone(), user.clone());
    preflight.validate_only = true;
    let rejected = schema.execute(request(invalid_plan).data(preflight)).await;
    assert!(!rejected.errors.is_empty());
    let exhausted = Caller::new(state.clone(), user.clone());
    assert!(exhausted.charge(MAX_COST).is_ok());
    let limited = schema.execute(request(plan.clone()).data(exhausted)).await;
    let failure = serde_json::to_value(limited)?;
    assert_eq!(failure["errors"][0]["extensions"]["code"], "COST_LIMIT");
    let response = schema.execute(request(plan.clone()).data(caller)).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let result = &response.data.into_json()?["report"];
    assert_eq!(
        result["rows"],
        json!([
            {"id":1,"package":"one","static_analysis":[{"available":true}],"same_static":[{"available":true}],"fuzz":[]},
            {"id":1,"package":"one_duplicate_key","static_analysis":[{"available":true}],"same_static":[{"available":true}],"fuzz":[]}
        ])
    );
    assert_eq!(
        result["issues"],
        json!([
            {"state":"error","path":["source",2,"fuzz"]},
            {"state":"not_loaded","path":["source",3,"fuzz"]},
            {"state":"forbidden","path":["source",4,"fuzz"]}
        ])
    );
    assert_eq!(result["next"], JsonValue::Null);
    assert!(!cacheable.load(Ordering::Relaxed));
    assert!(incomplete.load(Ordering::Relaxed));
    {
        let batches = source.batches.lock().map_err(|error| error.to_string())?;
        let first: Vec<_> = (1..=6).map(|id| json!({"id":id})).collect();
        assert_eq!(
            *batches,
            vec![
                ("packages".to_owned(), vec![json!({})]),
                ("static_analysis".to_owned(), first.clone()),
                ("fuzz".to_owned(), first),
                (
                    "fuzz".to_owned(),
                    vec![
                        json!({"id":1,"cursor":"complete"}),
                        json!({"id":3,"cursor":"broken"})
                    ]
                ),
            ]
        );
    }
    plan["filter"] = json!({"field":"fuzz","op":"isNull"});
    let response = schema
        .execute(request(plan.clone()).data(Caller::new(Arc::clone(&state), user.clone())))
        .await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(response.data.into_json()?["report"]["rows"], json!([]));
    plan["filter"] = json!({"field":"id","op":"eq","value":3});
    let response = schema
        .execute(request(plan).data(Caller::new(state, user)))
        .await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data.into_json()?["report"]["rows"][0]["fuzz"],
        JsonValue::Null
    );
    Ok(())
}

#[test]
fn report_cursor_rejects_ordered_data_and_scope_drift() -> Result<(), Box<dyn std::error::Error>> {
    let alice = actor("alice");
    let mut input = json!({"source":{"connection":"catalog","name":"packages","variant":"rows","version":1},"first":1});
    let cache = cache::Caches::default();
    let parse = |input: &JsonValue| {
        Plan::parse(input.clone(), &alice, Some(&cache)).map_err(|error| error.message)
    };
    let rows = vec![json!({"id":10}), json!({"id":20})];
    let (page, after) = parse(&input)?
        .paginate(rows.clone(), true)
        .map_err(|error| error.message)?;
    assert_eq!(page, rows[..1]);
    input["after"] = json!(after.ok_or("first page did not return a cursor")?);
    assert!(Plan::parse(input.clone(), &actor("bob"), Some(&cache)).is_err());
    let next = parse(&input)?;
    assert_eq!(
        next.paginate(rows.clone(), true)
            .map_err(|error| error.message)?,
        (rows[1..].to_vec(), None)
    );
    assert!(
        next.paginate(rows.into_iter().rev().collect(), true)
            .is_err()
    );
    input["source"]["version"] = json!(2);
    assert!(parse(&input).is_err());
    Ok(())
}

#[test]
fn report_cursor_can_change_page_size_after_five_thousand_rows() -> Result<(), String> {
    let user = actor("reader");
    let mut input = json!({
        "source": {"connection":"catalog","name":"packages","variant":"rows","version":1},
        "first": 5_000,
    });
    let cache = cache::Caches::default();
    let rows = || (0..5_002).map(|id| json!({"id": id})).collect();
    let plan = Plan::parse(input.clone(), &user, Some(&cache)).map_err(|error| error.message)?;
    let (page, after) = plan.paginate(rows(), true).map_err(|error| error.message)?;
    assert_eq!(page.last(), Some(&json!({"id": 4_999})));
    input["after"] = json!(after.ok_or("first page has no cursor")?);
    input["first"] = json!(2);
    let second = Plan::parse(input, &user, Some(&cache)).map_err(|error| error.message)?;
    let (page, after) = second
        .paginate(rows(), true)
        .map_err(|error| error.message)?;
    assert_eq!(page, vec![json!({"id": 5_000}), json!({"id": 5_001})]);
    assert!(after.is_none());
    Ok(())
}

#[test]
fn stale_rows_require_a_sample_and_a_maximum_age() {
    let user = actor("reader");
    let mut input = json!({
        "source": {
            "connection":"catalog","name":"packages","variant":"rows","version":1,
            "allowStale":true
        },
    });
    assert!(Plan::parse(input.clone(), &user, None).is_err());
    input["source"]["maxAgeSeconds"] = json!(30);
    assert!(Plan::parse(input.clone(), &user, None).is_err());
    input["source"]["sample"] = json!("latest");
    let plan = Plan::parse(input, &user, None);
    assert!(plan.is_ok_and(|plan| plan.source.options.allow_stale));
}

#[test]
fn fallback_cannot_mix_live_pages_and_does_not_cover_acl_or_client_errors() {
    let user = actor("reader");
    let mut request = json!({"source":{
        "connection":"catalog","name":"items","variant":"rows","version":1,"fallbackToLatest":true
    }});
    assert!(Plan::parse(request.clone(), &user, None).is_ok());
    request["source"]["page"] = json!(true);
    assert!(Plan::parse(request.clone(), &user, None).is_err());
    request["source"]["page"] = json!(false);
    request["source"]["sample"] = json!("latest");
    assert!(Plan::parse(request, &user, None).is_err());
    for failure in [
        AppError::Forbidden,
        AppError::Unauthorized,
        AppError::RateLimited(1),
        AppError::NotFound,
    ] {
        assert!(!can_use_history(&failure));
    }
}

#[test]
fn report_drops_stale_data_and_discards_an_incomplete_page_chain() -> Result<(), String> {
    let stale = vec![json!({"seen":true})];
    assert_eq!(
        accepted_history(Ok(Some((stale.clone(), true))), false),
        Err(State::Stale)
    );
    assert_eq!(
        accepted_history(Ok(Some((stale.clone(), true))), true),
        Ok(Loaded {
            rows: stale,
            stale: true
        })
    );
    assert_eq!(accepted_history(Ok(None), true), Err(State::NotLoaded));
    assert_eq!(
        accepted_history(Ok(Some((Vec::new(), false))), true),
        Ok(Loaded::default())
    );
    let mut chain = Page::new(json!({})).map_err(|error| error.message)?;
    assert!(chain.accept(unfold(Loaded::fresh(vec![
        json!({"items":[{"id":1}],"next":"repeat"})
    ]))));
    assert!(!chain.accept(unfold(Loaded::fresh(vec![
        json!({"items":[],"next":"repeat"})
    ]))));
    assert_eq!(chain.rows, Err(State::Error));
    Ok(())
}
