use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex, OnceLock, PoisonError},
};

use async_graphql::{
    Error, QueryPathNode, QueryPathSegment, Request, ServerResult, Value,
    dynamic::{
        Field, FieldFuture, FieldValue, InputObject, InputValue, Object, ResolverContext, Type,
        TypeRef,
    },
    extensions::{
        Extension, ExtensionContext, ExtensionFactory, NextPrepareRequest, NextResolve, ResolveInfo,
    },
};
use serde_json::Value as JsonValue;
use svod_plugin_host::{Query, Scalar};

use super::Row;

type Fields = BTreeMap<String, Scalar>;

fn type_ref(ty: &Scalar, register: impl FnOnce(&Fields) -> String) -> TypeRef {
    let ty = match ty {
        Scalar::String => TypeRef::named(TypeRef::STRING),
        Scalar::Int => TypeRef::named(TypeRef::INT),
        Scalar::Float => TypeRef::named(TypeRef::FLOAT),
        Scalar::Boolean => TypeRef::named(TypeRef::BOOLEAN),
        Scalar::Json => TypeRef::named("JSON"),
        Scalar::List(item) => TypeRef::List(Box::new(type_ref(item, register))),
        Scalar::Object(fields) => TypeRef::named(register(fields)),
        Scalar::Nullable(inner) | Scalar::Optional(inner) => {
            return match type_ref(inner, register) {
                TypeRef::NonNull(ty) => *ty,
                ty => ty,
            };
        }
    };
    TypeRef::NonNull(Box::new(ty))
}

pub(super) fn input_fields(fields: &Fields, name: &str, types: &mut Vec<Type>) -> Vec<InputValue> {
    fields
        .iter()
        .map(|(key, ty)| {
            let ty = type_ref(ty, |fields| {
                let child = format!("Dto_{}_{name}_{key}", name.len());
                let mut input = InputObject::new(&child);
                for field in input_fields(fields, &child, types) {
                    input = input.field(field);
                }
                types.push(input.into());
                child
            });
            InputValue::new(key, ty)
        })
        .collect()
}

pub(super) fn output_object(fields: &Fields, name: String, types: &mut Vec<Type>) -> Object {
    let mut object = Object::new(&name);
    for (field, ty) in fields {
        let as_json = matches_json(ty);
        let ty = type_ref(ty, |fields| {
            let child = format!("Dto_{}_{name}_{field}", name.len());
            let output = output_object(fields, child.clone(), types);
            types.push(output.into());
            child
        });
        let key = field.clone();
        object = object.field(Field::new(field, ty, move |ctx| {
            FieldFuture::new({
                let value = ctx
                    .parent_value
                    .downcast_ref::<Row>()
                    .and_then(|row| row.get(&key))
                    .or_else(|| {
                        ctx.parent_value
                            .downcast_ref::<JsonValue>()
                            .and_then(|obj| obj.get(&key))
                    });
                async move {
                    let Some(value) = value.filter(|value| !value.is_null()) else {
                        return Ok(None);
                    };
                    if as_json {
                        return Ok(Some(FieldValue::value(Value::from_json(value.clone())?)));
                    }
                    Ok(Some(output_value(
                        value,
                        ctx.path_node.as_ref(),
                        ctx.data_opt(),
                    )))
                }
            })
        }));
    }
    object
}

fn matches_json(ty: &Scalar) -> bool {
    match ty {
        Scalar::Nullable(inner) | Scalar::Optional(inner) | Scalar::List(inner) => {
            matches_json(inner)
        }
        Scalar::Json => true,
        _ => false,
    }
}

fn output_value<'a>(
    value: &'a JsonValue,
    path: Option<&QueryPathNode<'_>>,
    nulls: Option<&NullPaths>,
) -> FieldValue<'a> {
    match value {
        JsonValue::Object(_) => FieldValue::borrowed_any(value),
        JsonValue::Array(items) => {
            let mut list = Vec::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                let child = QueryPathNode {
                    parent: path,
                    segment: QueryPathSegment::Index(index),
                };
                list.push(output_value(item, Some(&child), nulls));
            }
            FieldValue::list(list)
        }
        JsonValue::Null => {
            if let (Some(path), Some(nulls)) = (path, nulls) {
                nulls
                    .0
                    .get_or_init(Mutex::default)
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(path.to_string());
            }
            FieldValue::NULL
        }
        JsonValue::Bool(value) => FieldValue::value(Value::Boolean(*value)),
        JsonValue::String(value) => FieldValue::value(Value::String(value.clone())),
        JsonValue::Number(value) => FieldValue::value(Value::Number(value.clone())),
    }
}

#[derive(Default)]
struct NullPaths(OnceLock<Mutex<HashSet<String>>>);

pub(super) struct NullableListItems;

impl ExtensionFactory for NullableListItems {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Self)
    }
}

#[async_trait::async_trait]
impl Extension for NullableListItems {
    async fn prepare_request(
        &self,
        ctx: &ExtensionContext<'_>,
        request: Request,
        next: NextPrepareRequest<'_>,
    ) -> ServerResult<Request> {
        next.run(ctx, request.data(NullPaths::default())).await
    }

    async fn resolve(
        &self,
        ctx: &ExtensionContext<'_>,
        info: ResolveInfo<'_>,
        next: NextResolve<'_>,
    ) -> ServerResult<Option<Value>> {
        // shortcut: bypass dynamic resolution of null list items until async-graphql handles them.
        if matches!(info.path_node.segment, QueryPathSegment::Index(_))
            && let Some(paths) = ctx.data_opt::<NullPaths>().and_then(|nulls| nulls.0.get())
            && {
                let paths = paths.lock().unwrap_or_else(PoisonError::into_inner);
                !paths.is_empty() && paths.contains(&info.path_node.to_string())
            }
        {
            return Ok(None);
        }
        next.run(ctx, info).await
    }
}

pub(super) fn arguments(
    ctx: &ResolverContext<'_>,
    query: &Query,
) -> async_graphql::Result<JsonValue> {
    let env = ctx.query_env;
    let definitions = &env.operation.node.variable_definitions;
    let has_undefined = definitions.iter().any(|def| {
        let var = &def.node;
        var.var_type.node.nullable
            && var.default_value.is_none()
            && !env.variables.contains_key(&var.name.node)
    });
    let mut args = serde_json::Map::new();
    for (name, ty) in &query.inputs {
        let Some(value) = ctx.args.get(name) else {
            continue;
        };
        let value = if has_undefined
            && let Some((_, raw)) = ctx
                .item
                .node
                .arguments
                .iter()
                .find(|(key, _)| key.node.as_str() == name)
        {
            // Undefined variables are omitted from objects/arguments, rather than explicit nulls.
            let value = raw.node.clone().into_const_with(|name| {
                Ok::<_, Error>(
                    env.variables
                        .get(&name)
                        .cloned()
                        .or_else(|| {
                            definitions
                                .iter()
                                .find(|def| def.node.name.node == name)
                                .and_then(|def| {
                                    def.node
                                        .default_value
                                        .as_ref()
                                        .map(|value| value.node.clone())
                                })
                        })
                        .unwrap_or_else(|| Value::Binary(Default::default())),
                )
            })?;
            if matches!(value, Value::Binary(_)) {
                continue;
            }
            input_json(&value, ty, name)?
        } else {
            input_json(value.as_value(), ty, name)?
        };
        args.insert(name.clone(), value);
    }
    Ok(JsonValue::Object(args))
}

fn input_json(value: &Value, ty: &Scalar, name: &str) -> async_graphql::Result<JsonValue> {
    if matches!(value, Value::Null | Value::Binary(_)) {
        return Ok(JsonValue::Null);
    }
    match (ty, value) {
        (Scalar::Optional(inner) | Scalar::Nullable(inner), _) => input_json(value, inner, name),
        (Scalar::Object(fields), Value::Object(object)) => {
            let mut result = serde_json::Map::new();
            for (key, value) in object
                .iter()
                .filter(|(_, value)| !matches!(value, Value::Binary(_)))
            {
                let arg = if let Some(ty) = fields.get(key.as_str()) {
                    input_json(value, ty, name)?
                } else {
                    json(value)?
                };
                result.insert(key.to_string(), arg);
            }
            Ok(JsonValue::Object(result))
        }
        (Scalar::List(item), Value::List(items)) => items
            .iter()
            .map(|value| input_json(value, item, name))
            .collect::<async_graphql::Result<Vec<_>>>()
            .map(JsonValue::Array),
        (Scalar::List(item), _) => Ok(JsonValue::Array(vec![input_json(value, item, name)?])),
        (Scalar::Int, Value::Number(number))
            if !number.as_i64().is_some_and(|n| i32::try_from(n).is_ok()) =>
        {
            Err(Error::new(format!(
                "Argument {name} must be a signed 32-bit integer"
            )))
        }
        _ => json(value),
    }
}

fn json(value: &Value) -> async_graphql::Result<JsonValue> {
    serde_json::to_value(value).map_err(|error| Error::new(error.to_string()))
}
