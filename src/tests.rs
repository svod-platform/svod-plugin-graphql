use super::*;
use serde_json::json;

#[tokio::test]
async fn http_requires_authentication_and_caps_the_json_body()
-> Result<(), Box<dyn std::error::Error>> {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use svod_kernel::platform::Platform;
    use tower::ServiceExt;

    let router = GraphqlPlugin.routes().with_state(Arc::new(Platform::new()));
    for (query, expected) in [
        ("{ revision }".to_owned(), StatusCode::UNAUTHORIZED),
        (" ".repeat(MAX_BODY_BYTES), StatusCode::PAYLOAD_TOO_LARGE),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::post("/graphql")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({ "query": query }).to_string()))?,
            )
            .await?;
        assert_eq!(response.status(), expected);
    }
    Ok(())
}

#[tokio::test]
async fn empty_composition_has_a_lossless_revision_and_no_connections()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = compose(u64::MAX, vec![])?;
    let response = schema
        .execute("{ revision __schema { queryType { fields { name } } } }")
        .await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data.into_json()?,
        json!({
            "revision": "18446744073709551615",
            "__schema": {"queryType": {"fields": [{"name":"revision"}, {"name":"report"}, {"name":"explainReport"}]}}
        })
    );
    let response = schema
        .execute("{ connections { private { read { current { id } } } } }")
        .await;
    assert!(
        response
            .errors
            .iter()
            .any(|e| e.message.contains("connections"))
    );
    Ok(())
}

#[tokio::test]
async fn limits_reject_wide_operations_and_deep_introspection() -> Result<(), SchemaError> {
    let schema = compose(1, vec![])?;
    let fields = (0..=MAX_COMPLEXITY)
        .map(|i| format!("r{i}: revision "))
        .collect::<String>();
    let response = schema.execute(format!("{{ {fields} }}")).await;
    assert!(
        response
            .errors
            .iter()
            .any(|e| e.message.to_lowercase().contains("complex")),
        "{:?}",
        response.errors
    );

    let depth = MAX_DEPTH + 1;
    let query = format!(
        "{{ __type(name: \"Query\") {{ {} name {} }} }}",
        "ofType { ".repeat(depth),
        "}".repeat(depth)
    );
    let response = schema.execute(query).await;
    assert!(
        response
            .errors
            .iter()
            .any(|e| e.message.to_lowercase().contains("deep")),
        "{:?}",
        response.errors
    );
    Ok(())
}

struct LocalSource {
    id: &'static str,
    contracts: Vec<Query>,
    data: Vec<JsonValue>,
    batches: std::sync::Mutex<Vec<Vec<JsonValue>>>,
}

#[async_trait::async_trait]
impl StaticQuerySource for LocalSource {
    fn id(&self) -> &str {
        self.id
    }

    fn queries(&self) -> &[Query] {
        &self.contracts
    }

    async fn load(
        &self,
        user: &AuthUser,
        query: &Query,
        keys: &[JsonValue],
    ) -> ApiResult<Vec<ApiResult<Vec<JsonValue>>>> {
        if query.variant == "all" {
            return Ok(vec![Ok(self.data.clone())]);
        }
        let mut batches = self
            .batches
            .lock()
            .map_err(|error| AppError::Internal(error.to_string()))?;
        batches.push(keys.to_vec());
        Ok(keys
            .iter()
            .map(|key| {
                let id = key["id"]
                    .as_i64()
                    .ok_or_else(|| AppError::BadRequest("id".into()))?;
                let namespace = key["namespace"]
                    .as_str()
                    .ok_or_else(|| AppError::BadRequest("namespace".into()))?;
                Ok(match (id, namespace) {
                    (0, _) => Vec::new(),
                    (-1, _) => vec![json!({"label":false})],
                    _ => vec![json!({
                        "label": format!("{}:{namespace}:{id}", user.uid()),
                        "id": id,
                        "ns": namespace,
                    })],
                })
            })
            .collect())
    }
}

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

async fn scoped_platform(url: &str) -> TestResult<Platform> {
    use diesel_async::pooled_connection::AsyncDieselConnectionManager;
    use svod_kernel::{
        plugin::Permission,
        storage::{PgPool, Storage},
    };

    let mut platform = Platform::new();
    const QUERY_PERMISSIONS: &[Permission] = &[Permission::new(QUERY_ACTION, "Execute queries")];
    const LOCAL_PERMISSIONS: &[Permission] = &[
        Permission::new("local.read", "Read local records"),
        Permission::new("local.details", "Read local record details"),
    ];
    platform.provide(Arc::new(StaticPermissions::new([
        ("plugin-host", QUERY_PERMISSIONS),
        ("local", LOCAL_PERMISSIONS),
    ])?));
    let pool = PgPool::builder(AsyncDieselConnectionManager::new(url))
        .max_size(1)
        .build()?;
    platform.provide(Arc::new(Storage::Postgres(pool)));
    svod_plugin_rbac::RbacPlugin::core()
        .provide_ports(&mut platform)
        .await?;
    Ok(platform)
}

async fn local_source(data: Vec<JsonValue>) -> TestResult<(AppState, Arc<LocalSource>)> {
    let source = Arc::new(LocalSource {
        id: "local",
        contracts: serde_json::from_value(json!([
            {"name":"seed","variant":"all","version":1,"fields":{"id":"int","ns":"string"},
             "relations":{"cachedLookup":{"connection":"local","name":"lookup",
                 "variant":"by_key","version":1,"keys":{"id":"id","namespace":"ns"}}}},
            {"name":"lookup","variant":"by_key","version":1,
             "inputs":{"id":"int","namespace":"string"},
             "fields":{"label":"string","id":"int","ns":"string"}}
        ]))?,
        data,
        batches: std::sync::Mutex::default(),
    });
    let mut platform = scoped_platform("").await?;
    GraphqlSourcesPlugin::new(vec![source.clone()])?
        .provide_ports(&mut platform)
        .await?;
    Ok((Arc::new(platform), source))
}

fn local_user(uid: &str, role: &str) -> AuthUser {
    AuthUser {
        uid: uid.into(),
        sub: uid.into(),
        name: uid.into(),
        role: svod_kernel::domain::access::Role::new(role),
        model: Some(Arc::new(svod_plugin_rbac::role_model())),
    }
}

const BULK_QUERY: &str = r#"
    { connections { local { seed { all { _join { local { lookup {
        found: by_key(id:"id",namespace:"ns") { label }
    } } } } } } } }
"#;

#[tokio::test]
async fn static_sources_keep_distinct_namespaces_and_reject_duplicates() -> TestResult {
    let (_, mut first) = local_source(vec![json!({"id":7, "ns":"rc1"})]).await?;
    assert!(GraphqlSourcesPlugin::new(vec![first.clone(), first.clone()]).is_err());
    let other = Arc::new(LocalSource {
        id: "other",
        contracts: first.contracts.clone(),
        data: vec![json!({"id":8,"ns":"rc2"})],
        batches: std::sync::Mutex::default(),
    });
    let local = Arc::get_mut(&mut first).ok_or("example source still shared")?;
    local.contracts[0].relations.insert(
        "lookupInfo".into(),
        serde_json::from_value(json!({
            "connection":"other","name":"lookup","variant":"by_key","version":1,
            "keys":{"id":"id","namespace":"ns"}
        }))?,
    );

    // `compose` only receives RBAC-visible targets.
    let restricted = compose(0, vec![(Target::Static(first.clone()), vec![0, 1])])?;
    let fields = restricted
        .execute("{ __type(name:\"Row_5_local_4_seed_all\") { fields { name } } }")
        .await;
    assert!(fields.errors.is_empty(), "{:?}", fields.errors);
    let data = fields.data.into_json()?;
    let names = data["__type"]["fields"]
        .as_array()
        .ok_or("missing source row")?;
    assert!(names.iter().any(|field| field["name"] == "_join"));
    assert!(!names.iter().any(|field| field["name"] == "lookupInfo"));
    let mut platform = scoped_platform("").await?;
    GraphqlSourcesPlugin::new(vec![first, other.clone()])?
        .provide_ports(&mut platform)
        .await?;
    let request = Request::new(
        r#"{ connections { local { seed { all {
        lookupInfo {label}
        _join { other { lookup { by_key(id:"id",namespace:"ns") {label} } } }
    } } } other { seed { all {id} } } } }"#,
    );
    let response = execute_operation(
        Arc::new(platform),
        local_user("admin", "admin"),
        &Snapshot::default(),
        request,
    )
    .await?;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json()?;
    assert_eq!(
        data["connections"]["local"]["seed"]["all"][0]["_join"]["other"]["lookup"]["by_key"][0]["label"],
        "admin:rc1:7"
    );
    assert_eq!(
        data["connections"]["local"]["seed"]["all"][0]["lookupInfo"],
        json!([{"label":"admin:rc1:7"}]),
    );
    assert_eq!(data["connections"]["other"]["seed"]["all"][0]["id"], 8);
    assert_eq!(
        *other.batches.lock().map_err(|_| "poisoned")?,
        vec![vec![json!({"id":7,"namespace":"rc1"})]]
    );
    Ok(())
}

#[tokio::test]
async fn static_source_cannot_require_undeclared_or_dynamic_permissions() -> TestResult {
    let (_, source) = local_source(vec![]).await?;
    let mut platform = scoped_platform("").await?;
    for key in ["local.unknown", "integrations.example.read"] {
        let mut contracts = source.contracts.clone();
        contracts[1].required_permissions = vec![key.into()];
        let plugin = GraphqlSourcesPlugin::new(vec![Arc::new(LocalSource {
            id: "local",
            contracts,
            data: Vec::new(),
            batches: std::sync::Mutex::default(),
        })])?;
        assert!(plugin.provide_ports(&mut platform).await.is_err(), "{key}");
        assert!(platform.get::<GraphqlSourcesPlugin>().is_none());
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires SVOD_TEST_DATABASE_URL (isolated temporary tables)"]
async fn static_source_visibility_and_execution_follow_all_scoped_grants() -> TestResult {
    use diesel_async::SimpleAsyncConnection;
    use svod_kernel::storage::Storage;

    let mut platform = scoped_platform(&std::env::var("SVOD_TEST_DATABASE_URL")?).await?;
    GraphqlPlugin.provide_ports(&mut platform).await?;
    let (_, mut source) = local_source(vec![json!({"id":7,"ns":"rc1"})]).await?;
    let local = Arc::get_mut(&mut source).ok_or("example source still shared")?;
    local.contracts[1].required_permissions = vec!["local.read".into(), "local.details".into()];
    let other = Arc::new(LocalSource {
        id: "other",
        contracts: vec![local.contracts[1].clone()],
        data: vec![],
        batches: std::sync::Mutex::default(),
    });
    local.contracts.push(serde_json::from_value(json!({
        "name":"lookup","variant":"preview","version":1,"fields":{"label":"string"}
    }))?);
    GraphqlSourcesPlugin::new(vec![source.clone(), other])?
        .provide_ports(&mut platform)
        .await?;
    let state = Arc::new(platform);
    let storage = state.require::<Storage>();
    let pool = storage.pool().ok_or("missing pool")?;
    for migration in svod_plugin_rbac::RbacPlugin::core().migrations() {
        pool.get()
            .await?
            .batch_execute(&migration.sql.replace("CREATE TABLE", "CREATE TEMP TABLE"))
            .await?;
    }

    let user = local_user("member", "member");
    let snapshot = Snapshot::default();
    let introspection = r#"{
        root: __type(name:"Query") { fields { name } }
        connections: __type(name:"Connections") { fields { name } }
        variants: __type(name:"Variants_5_local_lookup") { fields { name } }
        row: __type(name:"Row_5_local_4_seed_all") { fields { name } }
        links: __type(name:"LinkedConnections") { fields { name } }
        protected: __type(name:"Row_5_local_6_lookup_by_key") { name }
    }"#;
    let inspect = |state: AppState, user: AuthUser| {
        let snapshot = &snapshot;
        async move {
            let response =
                execute_operation(state, user, snapshot, Request::new(introspection)).await?;
            assert!(response.errors.is_empty(), "{:?}", response.errors);
            Ok::<_, Box<dyn std::error::Error>>(response.data.into_json()?)
        }
    };
    let initial = inspect(state.clone(), user.clone()).await?;
    assert_eq!(
        initial["root"]["fields"],
        json!([{"name":"revision"},{"name":"report"},{"name":"explainReport"}])
    );
    assert!(initial["connections"].is_null());

    pool.get()
        .await?
        .batch_execute(
            "INSERT INTO svod_rbac_roles VALUES ('reader');
             INSERT INTO svod_rbac_user_roles VALUES ('member','reader');
             INSERT INTO svod_rbac_permissions VALUES
                ('reader','queries.execute','local'), ('reader','queries.execute','other'),
                ('reader','local.read','local'), ('reader','local.details','other')",
        )
        .await?;
    let incomplete = inspect(state.clone(), user.clone()).await?;
    assert_eq!(
        incomplete["connections"]["fields"],
        json!([{"name":"local"}])
    );
    assert_eq!(
        incomplete["variants"]["fields"],
        json!([{"name":"preview"}])
    );
    assert!(incomplete["links"].is_null());
    assert!(incomplete["protected"].is_null());
    let row_fields = incomplete["row"]["fields"]
        .as_array()
        .ok_or("missing row fields")?;
    assert!(
        !row_fields
            .iter()
            .any(|field| matches!(field["name"].as_str(), Some("_join" | "cachedLookup")))
    );

    pool.get()
        .await?
        .batch_execute(
            "INSERT INTO svod_rbac_permissions VALUES ('reader','local.details','local')",
        )
        .await?;
    let granted = inspect(state.clone(), user.clone()).await?;
    assert_eq!(granted["links"]["fields"], json!([{"name":"local"}]));
    assert!(granted["protected"].is_object());
    let operation = r#"{ connections { local {
        lookup { by_key(id:7,namespace:"rc1") { label } }
        seed { all {
            cachedLookup { label }
            _join { local { lookup { by_key(id:"id",namespace:"ns") { label } } } }
        } }
    } } }"#;
    let schema = schema_for(&state, &user, &snapshot).await?;
    let request = || Request::new(operation).data(Caller::new(state.clone(), user.clone()));
    let response = schema.execute(request()).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json()?;
    let local = &data["connections"]["local"];
    assert_eq!(local["lookup"]["by_key"], json!([{"label":"member:rc1:7"}]));
    assert_eq!(
        local["seed"]["all"][0]["cachedLookup"],
        local["lookup"]["by_key"]
    );
    assert_eq!(
        local["seed"]["all"][0]["_join"]["local"]["lookup"]["by_key"],
        local["lookup"]["by_key"]
    );
    let batch_count = source.batches.lock().map_err(|_| "poisoned")?.len();

    pool.get()
        .await?
        .batch_execute(
            "DELETE FROM svod_rbac_permissions
             WHERE role_name = 'reader' AND action = 'local.details' AND scope = 'local'",
        )
        .await?;
    // Resolvers must deny the call even if the request's schema still includes the fields.
    let response = schema.execute(request()).await;
    let errors = serde_json::to_value(response.errors)?;
    let errors = errors.as_array().ok_or("missing errors")?;
    assert_eq!(errors.len(), 3);
    assert!(
        errors
            .iter()
            .all(|error| error["extensions"]["code"] == "FORBIDDEN")
    );
    assert_eq!(
        source.batches.lock().map_err(|_| "poisoned")?.len(),
        batch_count
    );
    assert_eq!(inspect(state.clone(), user.clone()).await?, incomplete);
    Ok(())
}

#[tokio::test]
async fn registered_source_batches_composite_keys_and_isolates_errors_and_users() -> TestResult {
    let (state, source) = local_source(vec![
        json!({"id":1,"ns":"a"}),
        json!({"id":1,"ns":"b"}),
        json!({"id":1,"ns":"a"}),
        json!({"id":0,"ns":"a"}),
        json!({"id":-1,"ns":"a"}),
    ])
    .await?;
    let snapshot = Snapshot::default();

    for uid in ["alice", "bob"] {
        let response = execute_operation(
            state.clone(),
            local_user(uid, "admin"),
            &snapshot,
            Request::new(BULK_QUERY),
        )
        .await?;
        let errors = serde_json::to_value(response.errors)?;
        assert_eq!(errors.as_array().map(Vec::len), Some(1));
        assert_eq!(errors[0]["extensions"]["code"], "UPSTREAM_ERROR");
        assert_eq!(
            errors[0]["path"],
            json!([
                "connections",
                "local",
                "seed",
                "all",
                4,
                "_join",
                "local",
                "lookup",
                "found"
            ])
        );
        let data = response.data.into_json()?;
        let rows = data["connections"]["local"]["seed"]["all"]
            .as_array()
            .ok_or("missing rows")?;
        assert_eq!(rows.len(), 5);
        for (row, expected) in rows.iter().zip([
            json!([{"label":format!("{uid}:a:1")}]),
            json!([{"label":format!("{uid}:b:1")}]),
            json!([{"label":format!("{uid}:a:1")}]),
            json!([]),
            JsonValue::Null,
        ]) {
            assert_eq!(row["_join"]["local"]["lookup"]["found"], expected);
        }
    }

    let invalid = execute_operation(
        state,
        local_user("alice", "admin"),
        &snapshot,
        Request::new(BULK_QUERY.replace("id:\"id\"", "id:\"ns\"")),
    )
    .await?;
    assert_eq!(invalid.errors.len(), 5);
    assert!(invalid.errors.iter().all(|err| {
        serde_json::to_value(err).is_ok_and(|err| err["extensions"]["code"] == "BAD_USER_INPUT")
    }));
    let batches = source.batches.lock().map_err(|_| "poisoned")?;
    assert_eq!(batches.len(), 2);
    for keys in batches.iter() {
        assert_eq!(keys.len(), 4);
        for expected in [
            json!({"id":1,"namespace":"a"}),
            json!({"id":1,"namespace":"b"}),
            json!({"id":0,"namespace":"a"}),
            json!({"id":-1,"namespace":"a"}),
        ] {
            assert!(keys.contains(&expected));
        }
    }
    Ok(())
}

#[tokio::test]
async fn batches_are_bounded_and_cached_keys_still_consume_the_operation_budget() -> TestResult {
    let cap = Connection::MAX_BATCH_SIZE;
    let (state, source) = local_source(
        (0..MAX_CALLS + 1)
            .map(|index| json!({"id": 1 + index % (cap + 1), "ns":"a"}))
            .collect(),
    )
    .await?;
    let response = execute_operation(
        state,
        local_user("alice", "admin"),
        &Snapshot::default(),
        Request::new("{ connections { local { seed { all { cachedLookup { label } } } } } }"),
    )
    .await?;
    let errors = serde_json::to_value(response.errors)?;
    // The top-level read uses one call, then 63 of the 65 linked fields can run.
    assert_eq!(errors.as_array().map(Vec::len), Some(2));
    assert!(errors.as_array().is_some_and(|errors| {
        errors
            .iter()
            .all(|err| err["extensions"]["code"] == "CALL_LIMIT")
    }));
    let data = response.data.into_json()?;
    let rows = data["connections"]["local"]["seed"]["all"]
        .as_array()
        .ok_or("missing rows")?;
    let successful = rows
        .iter()
        .filter(|row| row["cachedLookup"].is_array())
        .count();
    assert_eq!(successful, MAX_CALLS - 1);
    let mut sizes: Vec<_> = source
        .batches
        .lock()
        .map_err(|_| "poisoned")?
        .iter()
        .map(Vec::len)
        .collect();
    sizes.sort_unstable();
    assert_eq!(sizes, vec![1, cap]);
    Ok(())
}

#[tokio::test]
async fn nested_join_reuses_a_key_loaded_in_an_earlier_wave() -> TestResult {
    let (state, source) = local_source(vec![json!({"id":1,"ns":"a"})]).await?;
    let request = Request::new(BULK_QUERY.replace(
        "{ label }",
        r#"{ _join { local { lookup { repeated: by_key(id:"id",namespace:"ns") { label } } } } }"#,
    ));
    let response = execute_operation(
        state,
        local_user("alice", "admin"),
        &Snapshot::default(),
        request,
    )
    .await?;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json()?;
    let stages = &data["connections"]["local"]["seed"]["all"][0]["_join"]["local"]["lookup"];
    assert_eq!(
        stages["found"][0]["_join"]["local"]["lookup"]["repeated"],
        json!([{"label":"alice:a:1"}]),
    );
    let batches = source.batches.lock().map_err(|_| "poisoned")?;
    assert_eq!(*batches, vec![vec![json!({"id":1,"namespace":"a"})]]);
    Ok(())
}

#[tokio::test]
async fn workflow_preflight_validates_the_live_schema_without_dispatching() -> TestResult {
    let (state, source) = local_source(vec![json!({"id":7,"ns":"rc1"})]).await?;
    let user = local_user("operator", "admin");
    let schema = schema_for(&state, &user, &Snapshot::default()).await?;
    let prepare = |query: &str| {
        Request::new(query)
            .data(Caller::new(state.clone(), user.clone()))
            .data(execution::Preflight)
    };
    let response = schema.execute(prepare(
        r#"query Row($id:Int!) { connections { local { lookup { by_key(id:$id, namespace:"rc1") { label } } } } }"#
    )).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(response.data, Value::Boolean(true));
    let invalid = schema
        .execute(prepare("{ connections { local { missing { version } } } }"))
        .await;
    assert!(!invalid.errors.is_empty());
    assert!(source.batches.lock().map_err(|_| "poisoned")?.is_empty());
    Ok(())
}

#[test]
fn operation_budget_applies_to_the_whole_fanout() {
    let calls = AtomicUsize::new(0);
    for _ in 0..MAX_CALLS {
        assert!(reserve_call(&calls).is_ok());
    }
    assert!(reserve_call(&calls).is_err());
}

#[tokio::test]
async fn linked_arguments_keep_both_parts_of_a_composite_key()
-> Result<(), Box<dyn std::error::Error>> {
    let query: Query = serde_json::from_value(json!({
        "name":"lookup", "variant":"by_key", "version":1,
        "inputs":{"revision":"int", "package":"string"}, "fields":{"name":"string"}
    }))?;
    let lookup = Field::new("by_key", TypeRef::named_nn(TypeRef::STRING), move |ctx| {
        let result = linked_arguments(&ctx, &query);
        FieldFuture::new(async move { Ok(Some(Value::String(result?.to_string()))) })
    })
    .argument(InputValue::new(
        "revision",
        TypeRef::named_nn(TypeRef::STRING),
    ))
    .argument(InputValue::new(
        "package",
        TypeRef::named_nn(TypeRef::STRING),
    ));
    let schema = Schema::build("Query", None, None)
        .register(Object::new("Query").field(Field::new(
            "release",
            TypeRef::named_nn("Row"),
            |_| {
                FieldFuture::new(async {
                    Ok(Some(FieldValue::owned_any(Row {
                        rows: Arc::new(vec![json!({"rev":17,"pkg":"libfoo"})]),
                        index: 0,
                    })))
                })
            },
        )))
        .register(Object::new("Row").field(link_namespace("_join", "Targets")))
        .register(Object::new("Targets").field(link_namespace("analysis", "Lookup")))
        .register(Object::new("Lookup").field(lookup))
        .finish()?;
    let operation =
        r#"{ release { _join { analysis { by_key(revision:"rev",package:"pkg") } } } }"#;
    let response = schema.execute(operation).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json()?;
    assert_eq!(
        serde_json::from_str::<JsonValue>(
            data["release"]["_join"]["analysis"]["by_key"]
                .as_str()
                .ok_or("missing composite key")?
        )?,
        json!({"revision":17,"package":"libfoo"})
    );
    let missing = schema
        .execute(operation.replace("\"rev\"", "\"absent\""))
        .await;
    assert!(
        missing
            .errors
            .iter()
            .any(|error| error.message.contains("revision"))
    );
    Ok(())
}

fn echo_schema(query: &Query) -> Result<Schema, SchemaError> {
    let mut types = Vec::new();
    let row = dto::output_object(&query.fields, "Row".into(), &mut types);
    let query = Arc::new(query.clone());
    let mut field = Field::new("current", TypeRef::named_nn_list("Row"), {
        let query = query.clone();
        move |ctx| {
            let query = query.clone();
            FieldFuture::new(async move {
                let args = dto::arguments(&ctx, &query)?;
                query.validate_args(&args).map_err(call_error)?;
                Ok(Some(Row::list(Arc::new(vec![args]))))
            })
        }
    });
    for input in dto::input_fields(&query.inputs, "EchoInput", &mut types) {
        field = field.argument(input);
    }
    let mut schema = Schema::build("Query", None, None)
        .register(async_graphql::dynamic::Scalar::new("JSON"))
        .extension(dto::NullableListItems)
        .register(Object::new("Query").field(namespace("info", "Info")))
        .register(Object::new("Info").field(field))
        .register(row);
    for ty in types {
        schema = schema.register(ty);
    }
    schema.finish()
}

#[tokio::test]
async fn json_scalar_preserves_unstructured_attributes() -> TestResult {
    let query = serde_json::from_value(json!({
        "name":"data","variant":"read","version":1,"inputs":{"attrs":"json"},"fields":{"attrs":"json"}
    }))?;
    let schema = echo_schema(&query)?;
    let attrs = json!({"a":null,"b":[],"c":[{"x":true}]});
    let result = schema
        .execute(
            Request::new("query($data: JSON!) { info { current(attrs:$data) { attrs } } }")
                .variables(Variables::from_json(json!({"data":attrs}))),
        )
        .await;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(
        result.data.into_json()?["info"]["current"][0]["attrs"],
        attrs
    );
    Ok(())
}

#[tokio::test]
async fn nested_inputs_and_rows_preserve_null_and_omission() -> TestResult {
    let input = json!({"details":{"object":{
        "items":{"list":{"nullable":{"object":{
            "count":"int", "note":{"optional":"string"}, "ready":{"nullable":"boolean"}
        }}}},
        "matrix":{"list":{"nullable":{"list":"int"}}},
        "optional":{"optional":{"nullable":"string"}}
    }}});
    let query: Query = serde_json::from_value(json!({
        "name":"info","variant":"current","version":1,"inputs":input,"fields":input
    }))?;
    let schema = echo_schema(&query)?;
    let operation = r#"query ($note: String) {
        info { current(details:{
            items:[null,{count:3,ready:null,note:$note}],
            matrix:[null,[1,2]]
        }) { details { items { __typename count note ready } matrix optional } } }
    }"#;
    let response = schema.execute(operation).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json()?;
    let details = &data["info"]["current"][0]["details"];
    assert_eq!(details["items"][0], JsonValue::Null);
    assert_eq!(details["items"][1]["count"], 3);
    assert_eq!(details["items"][1]["note"], JsonValue::Null);
    assert_eq!(details["items"][1]["ready"], JsonValue::Null);
    assert_eq!(details["matrix"], json!([null, [1, 2]]));
    assert_eq!(details["optional"], JsonValue::Null);

    let explicit_null = schema
        .execute(Request::new(operation).variables(Variables::from_json(json!({"note":null}))))
        .await;
    assert!(!explicit_null.errors.is_empty());
    let missing_required = schema.execute(operation.replace("ready:null,", "")).await;
    assert!(!missing_required.errors.is_empty());
    Ok(())
}

#[tokio::test]
async fn declared_scalars_round_trip_from_variables_and_rows()
-> Result<(), Box<dyn std::error::Error>> {
    let scalars = BTreeMap::from([
        ("label".into(), Scalar::String),
        ("count".into(), Scalar::Int),
        ("ratio".into(), Scalar::Float),
        ("ready".into(), Scalar::Boolean),
    ]);
    let q = Query {
        name: "info".into(),
        variant: "current".into(),
        version: 1,
        inputs: scalars.clone(),
        fields: scalars,
        publish: false,
        relations: BTreeMap::new(),
        required_permissions: Vec::new(),
    };
    let schema = echo_schema(&q)?;
    let operation = "query ($n: Int!) { info { current(count: $n, label: \"ok\", ratio: 1.5, ready: true) { label count ratio ready } } }";
    let response = schema
        .execute(Request::new(operation).variables(Variables::from_json(json!({"n": i32::MIN}))))
        .await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data.into_json()?,
        json!({
            "info": {"current": [{"label": "ok", "count": i32::MIN, "ratio": 1.5, "ready": true}]}
        })
    );
    let response = schema
        .execute(
            Request::new(operation)
                .variables(Variables::from_json(json!({"n": i64::from(i32::MAX) + 1}))),
        )
        .await;
    assert!(
        response
            .errors
            .iter()
            .any(|e| e.message.contains("32-bit integer")),
        "{:?}",
        response.errors
    );
    Ok(())
}
