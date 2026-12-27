use std::cmp::Ordering::{self, Equal, Greater, Less};

use serde_json::{Number, Value};

use crate::{charge, sorted};

const MAX_VALUE_DEPTH: usize = 64;

pub(crate) fn measure(value: &Value, budget: &mut usize) -> Result<(), String> {
    fn walk(value: &Value, depth: usize, budget: &mut usize) -> Result<(), String> {
        if depth >= MAX_VALUE_DEPTH {
            return Err(format!("JSON value exceeds {MAX_VALUE_DEPTH} levels"));
        }
        charge(1, budget)?;
        match value {
            Value::String(s) => charge(s.len(), budget),
            Value::Array(values) => values.iter().try_for_each(|v| walk(v, depth + 1, budget)),
            Value::Object(map) => map.iter().try_for_each(|(key, v)| {
                charge(key.len(), budget)?;
                walk(v, depth + 1, budget)
            }),
            _ => Ok(()),
        }
    }
    walk(value, 0, budget)
}

pub(crate) fn text_cmp(left: &str, right: &str, budget: &mut usize) -> Result<Ordering, String> {
    charge(1 + left.len().min(right.len()), budget)?;
    Ok(left.cmp(right))
}

#[derive(Clone, Copy)]
pub(crate) enum Numeric {
    Int(i128),
    Float(f64),
}

impl Numeric {
    pub(crate) fn parse(value: &Number) -> Result<Self, String> {
        if let Some(value) = value.as_i64() {
            Ok(Self::Int(value.into()))
        } else if let Some(value) = value.as_u64() {
            Ok(Self::Int(value.into()))
        } else {
            value
                .as_f64()
                .filter(|v| v.is_finite())
                .map(Self::Float)
                .ok_or_else(|| "number is outside supported range".into())
        }
    }

    fn cmp(&self, other: &Self) -> Ordering {
        fn int_float(int: i128, float: f64) -> Ordering {
            // JSON integers fit well inside i128, so saturation cannot produce false equality.
            int.cmp(&(float as i128)).then_with(|| {
                let fraction = float.fract();
                if fraction > 0.0 {
                    Less
                } else if fraction < 0.0 {
                    Greater
                } else {
                    Equal
                }
            })
        }
        match (*self, *other) {
            (Self::Int(a), Self::Int(b)) => a.cmp(&b),
            (Self::Int(a), Self::Float(b)) => int_float(a, b),
            (Self::Float(a), Self::Int(b)) => int_float(b, a).reverse(),
            (Self::Float(a), Self::Float(b)) => {
                if a == b {
                    Equal
                } else {
                    a.total_cmp(&b)
                }
            }
        }
    }
}

fn kind(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(_) => 2,
        Value::String(_) => 3,
        Value::Array(_) => 4,
        Value::Object(_) => 5,
    }
}

pub(crate) fn value_cmp(
    left: &Value,
    right: &Value,
    budget: &mut usize,
) -> Result<Ordering, String> {
    fn compare(
        left: &Value,
        right: &Value,
        depth: usize,
        budget: &mut usize,
    ) -> Result<Ordering, String> {
        if depth >= MAX_VALUE_DEPTH {
            return Err(format!("comparison exceeds {MAX_VALUE_DEPTH} JSON levels"));
        }
        charge(1, budget)?;
        match (left, right) {
            (Value::Bool(a), Value::Bool(b)) => Ok(a.cmp(b)),
            (Value::Number(a), Value::Number(b)) => Ok(Numeric::parse(a)?.cmp(&Numeric::parse(b)?)),
            (Value::String(a), Value::String(b)) => text_cmp(a, b, budget),
            (Value::Array(a), Value::Array(b)) => {
                for (a, b) in a.iter().zip(b) {
                    let cmp = compare(a, b, depth + 1, budget)?;
                    if cmp != Equal {
                        return Ok(cmp);
                    }
                }
                Ok(a.len().cmp(&b.len()))
            }
            (Value::Object(a), Value::Object(b)) => {
                charge(a.len(), budget)?;
                charge(b.len(), budget)?;
                let a = a.iter().collect::<Vec<_>>();
                let b = b.iter().collect::<Vec<_>>();
                let a_order = sorted(a.len(), budget, |i, j, budget| {
                    text_cmp(a[i].0, a[j].0, budget)
                })?;
                let b_order = sorted(b.len(), budget, |i, j, budget| {
                    text_cmp(b[i].0, b[j].0, budget)
                })?;
                for (&i, &j) in a_order.iter().zip(&b_order) {
                    let key_cmp = text_cmp(a[i].0, b[j].0, budget)?;
                    if key_cmp != Equal {
                        return Ok(key_cmp);
                    }
                    let cmp = compare(a[i].1, b[j].1, depth + 1, budget)?;
                    if cmp != Equal {
                        return Ok(cmp);
                    }
                }
                Ok(a.len().cmp(&b.len()))
            }
            _ => Ok(kind(left).cmp(&kind(right))),
        }
    }
    compare(left, right, 0, budget)
}
