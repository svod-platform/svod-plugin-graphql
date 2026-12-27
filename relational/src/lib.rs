use std::cmp::Ordering::{self, Equal, Greater, Less};

use serde_json::{Map, Value};

mod aggregate;
mod datum;
mod plan;

use datum::{measure, value_cmp};
use plan::{Comparison, Operand, Path, Plan, Predicate};

const MAX_ROWS: usize = 65_536;

/// Validates a complete plan without accessing any source rows.
pub fn validate(plan: &Value, budget: &mut usize) -> Result<(), String> {
    Plan::parse(plan, budget).map(|_| ())
}

/// Evaluates a predicate; `None` means unavailable evidence, not false.
pub fn matches(row: &Value, predicate: &Value, budget: &mut usize) -> Result<Option<bool>, String> {
    evaluate(row, None, &Predicate::parse(predicate, budget)?, budget)
}

/// Applies filtering, grouping/aggregation, distinct, then stable multi-key ordering.
pub fn select(
    mut rows: Vec<Value>,
    plan: &Value,
    budget: &mut usize,
) -> Result<Vec<Value>, String> {
    let plan = Plan::parse(plan, budget)?;
    if rows.len() > MAX_ROWS {
        return Err(format!("selection exceeds {MAX_ROWS} rows"));
    }
    charge(rows.len(), budget)?;
    if let Some(filter) = &plan.filter {
        try_retain(&mut rows, |row| {
            Ok(evaluate(row, None, filter, budget)? == Some(true))
        })?;
    }
    if !plan.group.is_empty() || !plan.aggregates.is_empty() {
        rows = group(&rows, &plan, budget)?;
    }
    if !plan.distinct.is_empty() && rows.len() > 1 {
        let flags = duplicates(rows.len(), budget, |a, b, budget| {
            key_cmp(&rows[a], &rows[b], &plan.distinct, budget)
        })?;
        let mut flags = flags.into_iter();
        rows.retain(|_| flags.next() == Some(false));
    }
    if !plan.order.is_empty() && rows.len() > 1 {
        let mut order = sorted(rows.len(), budget, |a, b, budget| {
            for key in &plan.order {
                let left = lookup(&rows[a], None, &key.field, budget)?;
                let right = lookup(&rows[b], None, &key.field, budget)?;
                let cmp = optional_cmp(left, right, budget)?;
                if cmp != Equal {
                    return Ok(if key.desc { cmp.reverse() } else { cmp });
                }
            }
            Ok(Equal)
        })?;
        charge(rows.len(), budget)?;
        for start in 0..order.len() {
            let mut cursor = start;
            while order[cursor] != cursor {
                let next = order[cursor];
                order[cursor] = cursor;
                if next == start {
                    break;
                }
                rows.swap(cursor, next);
                cursor = next;
            }
        }
    }
    Ok(rows)
}

fn try_retain<T>(
    items: &mut Vec<T>,
    mut keep: impl FnMut(&T) -> Result<bool, String>,
) -> Result<(), String> {
    let mut result = Ok(());
    items.retain(|item| {
        if result.is_err() {
            return false;
        }
        match keep(item) {
            Ok(retain) => retain,
            Err(err) => {
                result = Err(err);
                false
            }
        }
    });
    result
}

fn charge(amount: usize, budget: &mut usize) -> Result<(), String> {
    match budget.checked_sub(amount) {
        Some(remaining) => {
            *budget = remaining;
            Ok(())
        }
        None => {
            *budget = 0;
            Err("relational budget exhausted".into())
        }
    }
}

fn lookup<'a>(
    row: &'a Value,
    parent: Option<&'a Value>,
    path: &Path<'_>,
    budget: &mut usize,
) -> Result<Option<&'a Value>, String> {
    let mut current = if path.parent { parent } else { Some(row) };
    for key in &path.parts {
        charge(1 + key.len(), budget)?;
        current = current.and_then(|v| v.get(*key));
        if current.is_none() {
            break;
        }
    }
    Ok(current)
}

fn evaluate(
    row: &Value,
    parent: Option<&Value>,
    predicate: &Predicate<'_>,
    budget: &mut usize,
) -> Result<Option<bool>, String> {
    charge(1, budget)?;
    match predicate {
        Predicate::And(children) | Predicate::Or(children) => {
            let decisive = matches!(predicate, Predicate::Or(_));
            let mut unknown = false;
            for child in children {
                match evaluate(row, parent, child, budget)? {
                    Some(value) if value == decisive => return Ok(Some(value)),
                    None => unknown = true,
                    Some(_) => {}
                }
            }
            Ok((!unknown).then_some(!decisive))
        }
        Predicate::Not(child) => Ok(evaluate(row, parent, child, budget)?.map(|v| !v)),
        Predicate::Exists {
            path,
            negated,
            filter,
        } => {
            let Some(relation) = lookup(row, parent, path, budget)?.and_then(Value::as_array)
            else {
                return Ok(None);
            };
            let mut unknown = false;
            for child in relation {
                charge(1, budget)?;
                let matched = if !child.is_object() {
                    None
                } else if let Some(filter) = filter {
                    evaluate(child, Some(row), filter, budget)?
                } else {
                    Some(true)
                };
                match matched {
                    Some(true) => return Ok(Some(!*negated)),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            Ok((!unknown).then_some(*negated))
        }
        Predicate::Compare { field, op, right } => {
            let Some(left) = lookup(row, parent, field, budget)? else {
                return Ok(None);
            };
            let right = match right {
                None => return Ok(Some(left.is_null())),
                Some(Operand::Literal(value)) => *value,
                Some(Operand::Field(path)) => match lookup(row, parent, path, budget)? {
                    Some(value) => value,
                    None => return Ok(None),
                },
            };
            if !matches!(op, Comparison::Eq | Comparison::Ne)
                && !matches!(
                    (left, right),
                    (Value::Bool(_), Value::Bool(_))
                        | (Value::Number(_), Value::Number(_))
                        | (Value::String(_), Value::String(_))
                )
            {
                return Ok(None);
            }
            let cmp = value_cmp(left, right, budget)?;
            let result = match op {
                Comparison::Eq => cmp == Equal,
                Comparison::Ne => cmp != Equal,
                Comparison::Gt => cmp == Greater,
                Comparison::Gte => cmp != Less,
                Comparison::Lt => cmp == Less,
                Comparison::Lte => cmp != Greater,
                Comparison::IsNull => left.is_null(),
            };
            Ok(Some(result))
        }
    }
}

fn optional_cmp(
    left: Option<&Value>,
    right: Option<&Value>,
    budget: &mut usize,
) -> Result<Ordering, String> {
    match (left, right) {
        (None, None) => Ok(Equal),
        (None, Some(_)) => Ok(Less),
        (Some(_), None) => Ok(Greater),
        (Some(a), Some(b)) => value_cmp(a, b, budget),
    }
}

fn key_cmp(
    left: &Value,
    right: &Value,
    paths: &[Path<'_>],
    budget: &mut usize,
) -> Result<Ordering, String> {
    for path in paths {
        let a = lookup(left, None, path, budget)?;
        let b = lookup(right, None, path, budget)?;
        let cmp = optional_cmp(a, b, budget)?;
        if cmp != Equal {
            return Ok(cmp);
        }
    }
    Ok(Equal)
}

fn sorted(
    len: usize,
    budget: &mut usize,
    mut cmp: impl FnMut(usize, usize, &mut usize) -> Result<Ordering, String>,
) -> Result<Vec<usize>, String> {
    charge(len, budget)?;
    let mut order: Vec<_> = (0..len).collect();
    if len < 2 {
        return Ok(order);
    }
    charge(len, budget)?;
    let mut scratch = vec![0; len];
    let mut width = 1usize;
    while width < len {
        charge(len, budget)?;
        for start in (0..len).step_by(width.saturating_mul(2)) {
            let middle = start.saturating_add(width).min(len);
            let end = middle.saturating_add(width).min(len);
            let (mut left, mut right) = (start, middle);
            for dest in &mut scratch[start..end] {
                if right == end
                    || (left < middle && cmp(order[left], order[right], budget)? != Greater)
                {
                    *dest = order[left];
                    left += 1;
                } else {
                    *dest = order[right];
                    right += 1;
                }
            }
        }
        std::mem::swap(&mut order, &mut scratch);
        width = width.saturating_mul(2);
    }
    Ok(order)
}

fn duplicates(
    len: usize,
    budget: &mut usize,
    mut cmp: impl FnMut(usize, usize, &mut usize) -> Result<Ordering, String>,
) -> Result<Vec<bool>, String> {
    let order = sorted(len, budget, &mut cmp)?;
    charge(len, budget)?;
    let mut flags = vec![false; len];
    for pair in order.windows(2) {
        if cmp(pair[0], pair[1], budget)? == Equal {
            flags[pair[1]] = true;
        }
    }
    Ok(flags)
}

fn group(rows: &[Value], plan: &Plan<'_>, budget: &mut usize) -> Result<Vec<Value>, String> {
    if plan.group.is_empty() {
        charge(rows.len(), budget)?;
        let indices: Vec<_> = (0..rows.len()).collect();
        return Ok(vec![group_row(rows, &indices, plan, budget)?]);
    }
    let order = sorted(rows.len(), budget, |a, b, budget| {
        key_cmp(&rows[a], &rows[b], &plan.group, budget)
    })?;
    charge(rows.len(), budget)?;
    let mut output = vec![None; rows.len()];
    let mut start = 0;
    while start < order.len() {
        let first = order[start];
        let mut end = start + 1;
        while end < order.len()
            && key_cmp(&rows[first], &rows[order[end]], &plan.group, budget)? == Equal
        {
            end += 1;
        }
        output[first] = Some(group_row(rows, &order[start..end], plan, budget)?);
        start = end;
    }
    Ok(output.into_iter().flatten().collect())
}

fn group_row(
    rows: &[Value],
    indices: &[usize],
    plan: &Plan<'_>,
    budget: &mut usize,
) -> Result<Value, String> {
    charge(1, budget)?;
    let mut output = Map::new();
    if let Some(&first) = indices.first() {
        for path in &plan.group {
            let Some(value) = lookup(&rows[first], None, path, budget)? else {
                continue;
            };
            let Some((leaf, parents)) = path.parts.split_last() else {
                return Err("empty groupBy path".into());
            };
            let mut map = &mut output;
            for &part in parents {
                charge(1 + part.len(), budget)?;
                map = map
                    .entry(part)
                    .or_insert_with(|| Value::Object(Map::new()))
                    .as_object_mut()
                    .ok_or("overlapping groupBy paths")?;
            }
            charge(1 + leaf.len(), budget)?;
            measure(value, budget)?;
            map.insert((*leaf).to_owned(), value.clone());
        }
    }
    for aggregate in &plan.aggregates {
        charge(1 + aggregate.alias.len(), budget)?;
        let value = aggregate::run(rows, indices, aggregate, budget)?;
        output.insert(aggregate.alias.to_owned(), value);
    }
    Ok(Value::Object(output))
}

#[cfg(test)]
mod tests;
