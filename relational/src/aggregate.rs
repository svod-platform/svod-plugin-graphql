use std::cmp::Ordering::{Greater, Less};

use serde_json::{Number, Value};

use crate::{
    charge,
    datum::{Numeric, measure, value_cmp},
    duplicates, lookup,
    plan::{Aggregate, AggregateOp::*},
};

pub(crate) fn run<'a>(
    rows: &'a [Value],
    indices: &[usize],
    aggregate: &Aggregate<'_>,
    budget: &mut usize,
) -> Result<Value, String> {
    let Some(path) = &aggregate.field else {
        return Ok(Value::from(indices.len()));
    };
    let mut count = 0;
    let mut total = Total::default();
    let mut extreme = None;
    let mut distinct_values = Vec::new();
    let mut add = |value: &'a Value, budget: &mut usize| -> Result<(), String> {
        charge(1, budget)?;
        count += 1;
        match aggregate.op {
            Count => {}
            Sum | Avg => {
                let Value::Number(number) = value else {
                    return Err("SUM/AVG requires numeric values".into());
                };
                total.add(Numeric::parse(number)?)?;
            }
            Min | Max => {
                let wanted = if aggregate.op == Min { Less } else { Greater };
                if let Some(previous) = extreme {
                    if value_cmp(value, previous, budget)? == wanted {
                        extreme = Some(value);
                    }
                } else {
                    extreme = Some(value);
                }
            }
            Distinct => {
                measure(value, budget)?;
                distinct_values.push(value.clone());
            }
        }
        Ok(())
    };
    if aggregate.distinct && !matches!(aggregate.op, Min | Max) {
        charge(indices.len(), budget)?;
        let mut values = Vec::new();
        for &index in indices {
            if let Some(value) = lookup(&rows[index], None, path, budget)?.filter(|v| !v.is_null())
            {
                values.push(value);
            }
        }
        let flags = duplicates(values.len(), budget, |a, b, budget| {
            value_cmp(values[a], values[b], budget)
        })?;
        for (value, duplicate) in values.into_iter().zip(flags) {
            if !duplicate {
                add(value, budget)?;
            }
        }
    } else {
        for &index in indices {
            if let Some(value) = lookup(&rows[index], None, path, budget)?.filter(|v| !v.is_null())
            {
                add(value, budget)?;
            }
        }
    }
    match aggregate.op {
        Count => Ok(Value::from(count)),
        Sum | Avg if count == 0 => Ok(Value::Null),
        Sum => total.finish(1),
        Avg => total.finish(count),
        Min | Max => match extreme {
            Some(value) => {
                measure(value, budget)?;
                Ok(value.clone())
            }
            None => Ok(Value::Null),
        },
        Distinct => Ok(Value::Array(distinct_values)),
    }
}

#[derive(Default)]
struct Total {
    integer: i128,
    sum: f64,
    correction: f64,
    scale: Option<f64>,
}

impl Total {
    fn add(&mut self, value: Numeric) -> Result<(), String> {
        match value {
            Numeric::Int(value) => {
                self.integer = self
                    .integer
                    .checked_add(value)
                    .ok_or("integer aggregate overflow")?;
            }
            Numeric::Float(value) => self.add_float(value),
        }
        Ok(())
    }

    fn add_float(&mut self, value: f64) {
        let mut scale = self.scale.unwrap_or(1.0);
        let mut value = value / scale;
        let mut next = self.sum + value;
        if !next.is_finite() {
            // Halve both terms before adding so a finite average need not have a finite sum.
            scale *= 2.0;
            self.sum *= 0.5;
            self.correction *= 0.5;
            value *= 0.5;
            next = self.sum + value;
        }
        self.correction += if self.sum.abs() >= value.abs() {
            (self.sum - next) + value
        } else {
            (value - next) + self.sum
        };
        self.sum = next;
        self.scale = Some(scale);
    }

    fn finish(mut self, divisor: usize) -> Result<Value, String> {
        if self.scale.is_none() {
            let divisor = divisor as i128;
            if self.integer % divisor == 0 {
                let rounded = self.integer / divisor;
                return i64::try_from(rounded)
                    .map(Value::from)
                    .or_else(|_| u64::try_from(rounded).map(Value::from))
                    .map_err(|_| "integer aggregate result is outside JSON integer range".into());
            }
            return float_json(self.integer as f64 / divisor as f64);
        }
        if self.integer != 0 {
            let high = self.integer as f64;
            let low = (self.integer - high as i128) as f64;
            self.add_float(high);
            self.add_float(low);
        }
        let sum = self.sum + self.correction;
        let divisor = divisor as f64;
        let mean = if sum.is_finite() {
            sum / divisor
        } else {
            self.sum / divisor + self.correction / divisor
        };
        float_json(mean * self.scale.unwrap_or(1.0))
    }
}

fn float_json(value: f64) -> Result<Value, String> {
    Number::from_f64(value)
        .map(Value::Number)
        .ok_or_else(|| "floating-point aggregate overflow".into())
}
