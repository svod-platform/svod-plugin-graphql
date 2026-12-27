use std::collections::BTreeSet;

use serde_json::{Map, Value};

use crate::{charge, datum::measure};

const MAX_KEYS: usize = 128;
const MAX_PATH_BYTES: usize = 512;
const MAX_PATH_SEGMENTS: usize = 32;
const MAX_PREDICATE_DEPTH: usize = 32;

pub(crate) struct Path<'a> {
    pub(crate) parent: bool,
    pub(crate) parts: Vec<&'a str>,
}

impl<'a> Path<'a> {
    fn parse(value: &'a Value, parent_allowed: bool) -> Result<Self, String> {
        let text = text(value, "field path")?;
        let parent = text.starts_with("$parent.");
        if text.len() > MAX_PATH_BYTES || (parent && !parent_allowed) {
            return Err(format!("invalid field path: {text}"));
        }
        let path = if parent { &text[8..] } else { text };
        let parts: Vec<_> = path.split('.').collect();
        if parts.len() > MAX_PATH_SEGMENTS || !parts.iter().all(|part| segment(part)) {
            return Err(format!("invalid field path: {text}"));
        }
        Ok(Self { parent, parts })
    }
}

pub(crate) enum Predicate<'a> {
    And(Vec<Self>),
    Or(Vec<Self>),
    Not(Box<Self>),
    Exists {
        path: Path<'a>,
        negated: bool,
        filter: Option<Box<Self>>,
    },
    Compare {
        field: Path<'a>,
        op: Comparison,
        right: Option<Operand<'a>>,
    },
}

pub(crate) enum Operand<'a> {
    Field(Path<'a>),
    Literal(&'a Value),
}

#[derive(Clone, Copy)]
pub(crate) enum Comparison {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
    IsNull,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AggregateOp {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    Distinct,
}

pub(crate) struct Aggregate<'a> {
    pub(crate) op: AggregateOp,
    pub(crate) field: Option<Path<'a>>,
    pub(crate) alias: &'a str,
    pub(crate) distinct: bool,
}

pub(crate) struct Order<'a> {
    pub(crate) field: Path<'a>,
    pub(crate) desc: bool,
}

pub(crate) struct Plan<'a> {
    pub(crate) filter: Option<Predicate<'a>>,
    pub(crate) group: Vec<Path<'a>>,
    pub(crate) aggregates: Vec<Aggregate<'a>>,
    pub(crate) order: Vec<Order<'a>>,
    pub(crate) distinct: Vec<Path<'a>>,
}

fn text<'a>(value: &'a Value, what: &str) -> Result<&'a str, String> {
    value
        .as_str()
        .ok_or_else(|| format!("{what} must be a string"))
}

fn segment(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with('$')
        && !value
            .chars()
            .any(|c| c == '.' || c.is_whitespace() || c.is_control())
}

fn object<'a>(
    value: &'a Value,
    what: &str,
    keys: &[&str],
) -> Result<&'a Map<String, Value>, String> {
    let map = value
        .as_object()
        .ok_or_else(|| format!("{what} must be an object"))?;
    if let Some(key) = map.keys().find(|key| !keys.contains(&key.as_str())) {
        return Err(format!("unknown {what} key: {key}"));
    }
    Ok(map)
}

fn required<'a>(map: &'a Map<String, Value>, key: &str) -> Result<&'a Value, String> {
    map.get(key).ok_or_else(|| format!("missing {key}"))
}

fn flag(map: &Map<String, Value>, key: &str) -> Result<bool, String> {
    map.get(key).map_or(Ok(false), |v| {
        v.as_bool()
            .ok_or_else(|| format!("{key} must be a boolean"))
    })
}

fn list<'a>(map: &'a Map<String, Value>, key: &str) -> Result<&'a [Value], String> {
    let Some(value) = map.get(key) else {
        return Ok(&[]);
    };
    let items = value
        .as_array()
        .ok_or_else(|| format!("{key} must be an array"))?;
    if items.len() > MAX_KEYS {
        return Err(format!("{key} exceeds {MAX_KEYS} entries"));
    }
    Ok(items)
}

impl<'a> Predicate<'a> {
    pub(crate) fn parse(value: &'a Value, budget: &mut usize) -> Result<Self, String> {
        measure(value, budget)?;
        Self::node(value, false, 0)
    }

    fn node(value: &'a Value, parent_allowed: bool, depth: usize) -> Result<Self, String> {
        if depth >= MAX_PREDICATE_DEPTH {
            return Err(format!("predicate exceeds {MAX_PREDICATE_DEPTH} levels"));
        }
        let map = value.as_object().ok_or("predicate must be an object")?;
        for (key, is_and) in [("and", true), ("or", false)] {
            if map.contains_key(key) {
                object(value, "predicate", &[key])?;
                let items = list(map, key)?;
                if items.is_empty() {
                    return Err(format!("{key} must not be empty"));
                }
                let children = items
                    .iter()
                    .map(|v| Self::node(v, parent_allowed, depth + 1))
                    .collect::<Result<_, _>>()?;
                return Ok(if is_and {
                    Self::And(children)
                } else {
                    Self::Or(children)
                });
            }
        }
        if let Some(child) = map.get("not") {
            object(value, "predicate", &["not"])?;
            return Ok(Self::Not(Box::new(Self::node(
                child,
                parent_allowed,
                depth + 1,
            )?)));
        }
        for (key, negated) in [("exists", false), ("notExists", true)] {
            if let Some(path) = map.get(key) {
                object(value, "predicate", &[key, "where"])?;
                let filter = map
                    .get("where")
                    .map(|v| Self::node(v, true, depth + 1).map(Box::new))
                    .transpose()?;
                return Ok(Self::Exists {
                    path: Path::parse(path, parent_allowed)?,
                    negated,
                    filter,
                });
            }
        }
        object(value, "predicate", &["field", "op", "value", "otherField"])?;
        let field = Path::parse(required(map, "field")?, parent_allowed)?;
        let op = match text(required(map, "op")?, "op")? {
            "eq" => Comparison::Eq,
            "ne" => Comparison::Ne,
            "gt" => Comparison::Gt,
            "gte" => Comparison::Gte,
            "lt" => Comparison::Lt,
            "lte" => Comparison::Lte,
            "isNull" => Comparison::IsNull,
            other => return Err(format!("unknown comparison: {other}")),
        };
        let right = match (op, map.get("value"), map.get("otherField")) {
            (Comparison::IsNull, None, None) => None,
            (Comparison::IsNull, _, _) => return Err("isNull does not take a right operand".into()),
            (_, Some(v), None) => Some(Operand::Literal(v)),
            (_, None, Some(v)) => Some(Operand::Field(Path::parse(v, parent_allowed)?)),
            _ => return Err("comparison requires exactly one of value or otherField".into()),
        };
        Ok(Self::Compare { field, op, right })
    }
}

impl<'a> Plan<'a> {
    pub(crate) fn parse(value: &'a Value, budget: &mut usize) -> Result<Self, String> {
        measure(value, budget)?;
        let map = object(
            value,
            "plan",
            &["filter", "groupBy", "aggregates", "orderBy", "distinct"],
        )?;
        let filter = map
            .get("filter")
            .map(|v| Predicate::node(v, false, 0))
            .transpose()?;
        let paths = |key| {
            list(map, key)?
                .iter()
                .map(|v| Path::parse(v, false))
                .collect::<Result<Vec<_>, _>>()
        };
        let group = paths("groupBy")?;
        let distinct = paths("distinct")?;
        let mut group_paths = group
            .iter()
            .map(|path| path.parts.as_slice())
            .collect::<Vec<_>>();
        charge(group_paths.len().pow(2), budget)?;
        group_paths.sort_unstable();
        if group_paths
            .windows(2)
            .any(|pair| pair[1].starts_with(pair[0]))
        {
            return Err("overlapping groupBy paths".into());
        }
        let group_roots: BTreeSet<_> = group.iter().map(|path| path.parts[0]).collect();
        let mut aliases = BTreeSet::new();
        let mut aggregates = Vec::new();
        for value in list(map, "aggregates")? {
            let item = object(value, "aggregate", &["op", "field", "as", "distinct"])?;
            let op = match text(required(item, "op")?, "aggregate op")? {
                "COUNT" => AggregateOp::Count,
                "SUM" => AggregateOp::Sum,
                "AVG" => AggregateOp::Avg,
                "MIN" => AggregateOp::Min,
                "MAX" => AggregateOp::Max,
                "DISTINCT" => AggregateOp::Distinct,
                other => return Err(format!("unknown aggregate: {other}")),
            };
            let alias = text(required(item, "as")?, "as")?;
            if alias.len() > MAX_PATH_BYTES
                || !segment(alias)
                || group_roots.contains(alias)
                || !aliases.insert(alias)
            {
                return Err(format!("invalid or overlapping aggregate alias: {alias}"));
            }
            let field = item
                .get("field")
                .map(|v| Path::parse(v, false))
                .transpose()?;
            let distinct = flag(item, "distinct")? || op == AggregateOp::Distinct;
            if field.is_none() && (op != AggregateOp::Count || distinct) {
                return Err("aggregate requires field".into());
            }
            aggregates.push(Aggregate {
                op,
                field,
                alias,
                distinct,
            });
        }
        let mut order = Vec::new();
        for value in list(map, "orderBy")? {
            let item = object(value, "orderBy entry", &["field", "desc"])?;
            order.push(Order {
                field: Path::parse(required(item, "field")?, false)?,
                desc: flag(item, "desc")?,
            });
        }
        Ok(Self {
            filter,
            group,
            aggregates,
            order,
            distinct,
        })
    }
}
