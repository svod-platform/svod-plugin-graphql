use std::{io::Write, ops::Deref, sync::Arc};

use async_graphql::{Error, ErrorExtensions, Result};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use svod_plugin_host::SnapshotCursor;

use super::{AuthUser, BTreeMap, MAX_RAW_ROWS, Query, Relation, cache::Caches};

const MAX_RELATIONS: usize = 32;
const MAX_KEYS: usize = 64;
const DEFAULT_FIRST: usize = 100;

pub(super) fn invalid(message: impl Into<String>) -> Error {
    Error::new(message).extend_with(|_, ext| ext.set("code", "BAD_USER_INPUT"))
}

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Options {
    pub sample: Option<i64>,
    pub max_age: Option<u32>,
    pub allow_stale: bool,
    pub fallback_to_latest: bool,
    pub page: bool,
}

impl Options {
    fn parse(object: &mut Map<String, Value>) -> Result<Self> {
        let sample = match object.remove("sample") {
            None => None,
            Some(Value::String(value)) if value == "latest" => Some(0),
            Some(value) => Some(
                value
                    .as_i64()
                    .filter(|&value| value > 0)
                    .ok_or_else(|| invalid("sample must be a positive integer or latest"))?,
            ),
        };
        let max_age = take(object, "maxAgeSeconds")?;
        if max_age.is_some() && sample.is_none() {
            return Err(invalid("maxAgeSeconds requires a historical sample"));
        }
        let allow_stale = take(object, "allowStale")?.unwrap_or(false);
        if allow_stale && max_age.is_none() {
            return Err(invalid("allowStale requires maxAgeSeconds"));
        }
        let fallback_to_latest = take(object, "fallbackToLatest")?.unwrap_or(false);
        let page = take(object, "page")?.unwrap_or(false);
        if fallback_to_latest && (sample.is_some() || page) {
            return Err(invalid(
                "fallbackToLatest needs a live query without page traversal",
            ));
        }
        Ok(Self {
            sample,
            max_age,
            allow_stale,
            fallback_to_latest,
            page,
        })
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pin {
    pub connection: String,
    name: String,
    variant: String,
    version: u32,
}

impl Pin {
    pub(super) fn matches(&self, query: &Query) -> bool {
        self.name == query.name && self.variant == query.variant && self.version == query.version
    }

    fn parse(object: Map<String, Value>) -> Result<Self> {
        let pin: Self = serde_json::from_value(Value::Object(object))
            .map_err(|error| invalid(format!("invalid query reference: {error}")))?;
        if !identifier(&pin.connection)
            || !identifier(&pin.name)
            || !identifier(&pin.variant)
            || pin.version == 0
        {
            return Err(invalid(
                "query reference requires identifiers and a positive version",
            ));
        }
        Ok(pin)
    }
}

pub(super) struct Source {
    pub pin: Pin,
    pub options: Options,
    pub args: Map<String, Value>,
}

impl Source {
    fn parse(mut object: Map<String, Value>) -> Result<Self> {
        let args = take(&mut object, "args")?.unwrap_or_default();
        let options = Options::parse(&mut object)?;
        Ok(Self {
            pin: Pin::parse(object)?,
            options,
            args,
        })
    }
}

pub(super) struct RequestedRelation {
    declared: Option<String>,
    pin: Option<Pin>,
    keys: BTreeMap<String, String>,
    pub args: Map<String, Value>,
    pub options: Options,
}

pub(super) struct ResolvedRelation<'a> {
    pub pin: Pin,
    pub keys: BTreeMap<String, String>,
    pub declared: Option<&'a Relation>,
}

impl RequestedRelation {
    fn parse(value: Value) -> Result<Self> {
        let mut object = match value {
            Value::Bool(true) => Map::new(),
            Value::Object(object) => object,
            _ => return Err(invalid("relation must be a descriptor or true")),
        };
        let options = Options::parse(&mut object)?;
        let args = take(&mut object, "args")?.unwrap_or_default();
        let declared: Option<String> = take(&mut object, "relation")?;
        if declared.as_deref().is_some_and(|alias| !identifier(alias)) {
            return Err(invalid("invalid registry relation name"));
        }
        if object.is_empty() {
            return Ok(Self {
                declared,
                pin: None,
                keys: BTreeMap::new(),
                args,
                options,
            });
        }
        if declared.is_some() {
            return Err(invalid(
                "registry relation cannot override its target or keys",
            ));
        }
        let mut keys: BTreeMap<String, String> =
            take(&mut object, "keys")?.ok_or_else(|| invalid("custom relation requires keys"))?;
        if keys.len() > MAX_KEYS {
            return Err(invalid("too many relation keys"));
        }
        for (input, path) in &mut keys {
            if let Some(local) = path.strip_prefix("source.") {
                *path = local.to_owned();
            }
            if !identifier(input) || !path_ok(path) {
                return Err(invalid("invalid relation key or source path"));
            }
        }
        Ok(Self {
            declared: None,
            pin: Some(Pin::parse(object)?),
            keys,
            args,
            options,
        })
    }

    pub(super) fn resolve<'a>(
        &self,
        alias: &str,
        source: &'a Query,
    ) -> Result<ResolvedRelation<'a>> {
        if let Some(pin) = &self.pin {
            return Ok(ResolvedRelation {
                pin: Pin {
                    connection: pin.connection.clone(),
                    name: pin.name.clone(),
                    variant: pin.variant.clone(),
                    version: pin.version,
                },
                keys: self.keys.clone(),
                declared: None,
            });
        }
        let declared = source
            .relations
            .get(self.declared.as_deref().unwrap_or(alias))
            .ok_or_else(|| invalid(format!("unknown registry relation {alias}")))?;
        Ok(ResolvedRelation {
            pin: Pin {
                connection: declared.connection.clone(),
                name: declared.name.clone(),
                variant: declared.variant.clone(),
                version: declared.version,
            },
            keys: declared.keys.clone(),
            declared: Some(declared),
        })
    }
}

pub(in crate::report) struct Plan {
    prepared: Arc<Prepared>,
    pub after: Option<Cursor>,
    pub first: usize,
    scope: String,
}

pub(crate) struct Prepared {
    pub(super) source: Source,
    pub(super) relations: BTreeMap<String, RequestedRelation>,
    pub(super) algebra: Value,
    pub(super) validation_cost: usize,
}

impl Deref for Plan {
    type Target = Prepared;

    fn deref(&self) -> &Self::Target {
        &self.prepared
    }
}

impl Plan {
    pub(super) fn parse(raw: Value, user: &AuthUser, cache: Option<&Caches>) -> Result<Self> {
        let Value::Object(mut object) = raw else {
            return Err(invalid("report plan must be an object"));
        };
        let after = match object.remove("after") {
            None | Some(Value::Null) => None,
            Some(Value::String(after)) => Some(Cursor::parse(&after)?),
            _ => return Err(invalid("invalid report cursor")),
        };
        let first = take(&mut object, "first")?.unwrap_or(DEFAULT_FIRST);
        if !(1..=MAX_RAW_ROWS).contains(&first) {
            return Err(invalid(format!(
                "first must be between 1 and {MAX_RAW_ROWS}"
            )));
        }
        let mut canonical = Value::Object(object);
        canonical.sort_all_objects();
        let scope = fingerprint(&("report-v1", user.uid(), user.role.key(), &canonical))?;
        if after.as_ref().is_some_and(|cursor| cursor.scope() != scope) {
            return Err(invalid("report cursor belongs to a different plan or user"));
        }
        let prepared = if let Some(cache) = cache {
            let hash = fingerprint(&canonical)?;
            let salt = cache.ttl_salt(&hash);
            cache
                .plans
                .get_or_build(hash, salt, || Prepared::parse(canonical).map(Arc::new))?
        } else {
            Arc::new(Prepared::parse(canonical)?)
        };
        Ok(Self {
            prepared,
            after,
            first,
            scope,
        })
    }
}

impl Prepared {
    fn parse(value: Value) -> Result<Self> {
        let Value::Object(mut object) = value else {
            return Err(invalid("report plan must be an object"));
        };
        let source = Source::parse(
            take(&mut object, "source")?.ok_or_else(|| invalid("report source is required"))?,
        )?;
        let requested: Map<String, Value> = take(&mut object, "relations")?.unwrap_or_default();
        if requested.len() > MAX_RELATIONS {
            return Err(invalid("too many report relations"));
        }
        let mut relations = BTreeMap::new();
        for (alias, value) in requested {
            if !identifier(&alias) {
                return Err(invalid("invalid report relation alias"));
            }
            relations.insert(alias, RequestedRelation::parse(value)?);
        }
        if let Some(key) = object.keys().find(|key| {
            !["filter", "groupBy", "aggregates", "orderBy", "distinct"].contains(&key.as_str())
        }) {
            return Err(invalid(format!("unknown report plan key {key}")));
        }
        let algebra = Value::Object(object);
        let mut budget = super::MAX_COST;
        svod_relational::validate(&algebra, &mut budget).map_err(|message| {
            if message == "relational budget exhausted" {
                super::cost_limit()
            } else {
                invalid(message)
            }
        })?;
        Ok(Self {
            source,
            relations,
            algebra,
            validation_cost: super::MAX_COST - budget,
        })
    }

    pub(super) fn grouped(&self) -> bool {
        ["groupBy", "aggregates"].iter().any(|key| {
            self.algebra
                .get(key)
                .and_then(Value::as_array)
                .is_some_and(|values| !values.is_empty())
        })
    }
}

impl Plan {
    pub(super) fn paginate(
        &self,
        mut rows: Vec<Value>,
        complete: bool,
    ) -> Result<(Vec<Value>, Option<String>)> {
        let (offset, expected) = match &self.after {
            None => (0, None),
            Some(Cursor::Memory { offset, anchor, .. }) => (*offset, Some(anchor.as_str())),
            Some(Cursor::Snapshot { .. }) => {
                return Err(invalid("report cursor requires PostgreSQL"));
            }
        };
        let end = offset.saturating_add(self.first);
        let next = if complete && end < rows.len() {
            Some(end)
        } else {
            None
        };
        let digest = if self.after.is_some() || next.is_some() {
            rows.iter_mut().for_each(Value::sort_all_objects);
            Some(fingerprint(&rows)?)
        } else {
            None
        };
        if let Some(expected) = expected {
            if offset >= rows.len()
                || digest
                    .as_deref()
                    .is_none_or(|digest| anchor(&self.scope, digest, offset) != expected)
            {
                return Err(invalid(
                    "report cursor no longer matches the ordered result",
                ));
            }
        }
        let next = next.zip(digest).map(|(index, digest)| {
            format!(
                "{index}.{}.{}",
                self.scope,
                anchor(&self.scope, &digest, index)
            )
        });
        Ok((
            rows.into_iter().skip(offset).take(self.first).collect(),
            next,
        ))
    }
}

pub(super) enum Cursor {
    Memory {
        offset: usize,
        scope: String,
        anchor: String,
    },
    Snapshot {
        revision: u64,
        scope: String,
        cursor: SnapshotCursor,
    },
}

impl Plan {
    pub(super) fn snapshot_after(&self, revision: u64) -> Result<Option<SnapshotCursor>> {
        match &self.after {
            None => Ok(None),
            Some(Cursor::Snapshot {
                revision: expected,
                cursor,
                ..
            }) if *expected == revision => Ok(Some(cursor.clone())),
            _ => Err(invalid(
                "report cursor belongs to a different source revision",
            )),
        }
    }

    pub(super) fn snapshot_next(&self, revision: u64, cursor: &SnapshotCursor) -> Result<String> {
        let cursor =
            serde_json::to_string(cursor).map_err(|_| invalid("invalid snapshot cursor"))?;
        Ok(format!("pg.{}.{revision}.{cursor}", self.scope))
    }
}

impl Cursor {
    fn scope(&self) -> &str {
        match self {
            Self::Memory { scope, .. } | Self::Snapshot { scope, .. } => scope,
        }
    }

    fn parse(text: &str) -> Result<Self> {
        if let Some(token) = text.strip_prefix("pg.") {
            if token.len() > 16_384 {
                return Err(invalid("invalid snapshot cursor"));
            }
            let (scope, rest) = token
                .split_once('.')
                .ok_or_else(|| invalid("invalid snapshot cursor"))?;
            let (revision, cursor) = rest
                .split_once('.')
                .ok_or_else(|| invalid("invalid snapshot cursor"))?;
            return Ok(Self::Snapshot {
                scope: scope.to_owned(),
                revision: revision
                    .parse()
                    .map_err(|_| invalid("invalid snapshot cursor"))?,
                cursor: serde_json::from_str(cursor)
                    .map_err(|_| invalid("invalid snapshot cursor"))?,
            });
        }
        if text.len() > 140 {
            return Err(invalid("invalid report cursor"));
        }
        let mut parts = text.split('.');
        let offset: usize = parts
            .next()
            .and_then(|value| value.parse().ok())
            .filter(|&index| (1..MAX_RAW_ROWS).contains(&index))
            .ok_or_else(|| invalid("invalid report cursor"))?;
        let hash = |part: Option<&str>| {
            part.filter(|part| {
                part.len() == 64 && part.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
            .map(str::to_owned)
            .ok_or_else(|| invalid("invalid report cursor"))
        };
        let scope = hash(parts.next())?;
        let anchor = hash(parts.next())?;
        if parts.next().is_some() {
            return Err(invalid("invalid report cursor"));
        }
        Ok(Self::Memory {
            offset,
            scope,
            anchor,
        })
    }
}

fn fingerprint(value: &impl serde::Serialize) -> Result<String> {
    #[derive(Default)]
    struct HashWriter(Sha256);
    impl Write for HashWriter {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.update(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = HashWriter::default();
    serde_json::to_writer(&mut writer, value)
        .map_err(|_| Error::new("Cannot fingerprint report"))?;
    Ok(format!("{:x}", writer.0.finalize()))
}

fn anchor(scope: &str, digest: &str, offset: usize) -> String {
    let mut hash = Sha256::new();
    hash.update(scope);
    hash.update(digest);
    hash.update((offset as u64).to_be_bytes());
    format!("{:x}", hash.finalize())
}

fn take<T: DeserializeOwned>(object: &mut Map<String, Value>, key: &str) -> Result<Option<T>> {
    object
        .remove(key)
        .map(|value| {
            serde_json::from_value(value).map_err(|_| invalid(format!("invalid report {key}")))
        })
        .transpose()
}

fn identifier(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && !text.starts_with("__")
        && !text.as_bytes()[0].is_ascii_digit()
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn path_ok(path: &str) -> bool {
    path.len() <= 512
        && path.split('.').count() <= 32
        && path.split('.').all(|segment| {
            !segment.is_empty()
                && !segment.starts_with('$')
                && !segment.chars().any(|c| c.is_whitespace() || c.is_control())
        })
}
