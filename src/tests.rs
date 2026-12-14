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
    let schema = compose(u64::MAX, [])?;
    let response = schema
        .execute("{ revision __schema { queryType { fields { name } } } }")
        .await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data.into_json()?,
        json!({
            "revision": "18446744073709551615",
            "__schema": {"queryType": {"fields": [{"name": "revision"}]}}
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
    let schema = compose(1, [])?;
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
                    Ok(Some(FieldValue::owned_any(
                        json!({"rev":17,"pkg":"libfoo"}),
                    )))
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
    };
    let row = row(&q, "Row".to_owned());
    let mut field = Field::new("current", TypeRef::named_nn_list("Row"), {
        let q = q.clone();
        move |ctx| {
            let args = arguments(&ctx, &q);
            FieldFuture::new(
                async move { Ok(Some(FieldValue::list([FieldValue::owned_any(args?)]))) },
            )
        }
    });
    for (name, &ty) in &q.inputs {
        field = field.argument(InputValue::new(name, TypeRef::named_nn(scalar(ty))));
    }
    let schema = Schema::build("Query", None, None)
        .register(Object::new("Query").field(namespace("info", "Info")))
        .register(Object::new("Info").field(field))
        .register(row)
        .finish()?;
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
