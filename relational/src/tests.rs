use serde_json::{Value, json};

use super::{matches, select, validate};

const BUDGET: usize = 100_000;

fn matches_row(row: Value, predicate: Value) -> Result<Option<bool>, String> {
    let mut budget = BUDGET;
    matches(&row, &predicate, &mut budget)
}

fn selection(rows: Vec<Value>, plan: Value) -> Result<Vec<Value>, String> {
    let mut budget = BUDGET;
    select(rows, &plan, &mut budget)
}

#[test]
fn correlated_existence_does_not_invert_unknown_to_true() {
    let condition = json!({"field":"score","op":"gt","otherField":"$parent.score"});
    let any = json!({"exists":"fuzz","where":condition});
    let none = json!({"notExists":"fuzz","where":condition});
    let cases = [
        (json!({"score":5}), None),
        (json!({"score":5,"fuzz":null}), None),
        (json!({"score":5,"fuzz":[]}), Some(false)),
        (json!({"score":5,"fuzz":[{"score":4}]}), Some(false)),
        (json!({"score":5,"fuzz":[{"score":4},{}]}), None),
        (json!({"score":5,"fuzz":[null,{"score":6}]}), Some(true)),
    ];
    for (row, expected) in cases {
        assert_eq!(matches_row(row.clone(), any.clone()), Ok(expected));
        assert_eq!(
            matches_row(row.clone(), none.clone()),
            Ok(expected.map(|v| !v))
        );
        assert_eq!(
            matches_row(row, json!({"not":any})),
            Ok(expected.map(|v| !v))
        );
    }
}

#[test]
fn nested_boolean_evidence_and_explicit_null() {
    let is_null = json!({"field":"n","op":"isNull"});
    assert_eq!(
        matches_row(json!({"n":null}), is_null.clone()),
        Ok(Some(true))
    );
    assert_eq!(
        matches_row(json!({"n":[]}), is_null.clone()),
        Ok(Some(false))
    );
    assert_eq!(matches_row(json!({}), json!({"not":is_null})), Ok(None));
    let conditional = json!({"not":{"or":[
        {"and":[is_null, {"field":"x","op":"eq","value":1}]},
        {"field":"label","op":"eq","value":"ignore"}
    ]}});
    assert_eq!(
        matches_row(json!({"label":"keep","x":0}), conditional.clone()),
        Ok(Some(true))
    );
    assert_eq!(
        matches_row(json!({"label":"keep","x":1}), conditional.clone()),
        Ok(None)
    );
    assert_eq!(
        matches_row(json!({"label":"ignore","x":1}), conditional),
        Ok(Some(false))
    );
}

#[test]
fn nested_existence_correlates_to_the_immediate_parent() {
    let query = json!({"exists":"outer","where":{"exists":"inner","where":{
        "field":"score","op":"lt","otherField":"$parent.score"
    }}});
    assert_eq!(
        matches_row(
            json!({"score":1,"outer":[{"score":3,"inner":[{"score":2}]}]}),
            query.clone()
        ),
        Ok(Some(true))
    );
    assert_eq!(
        matches_row(json!({"score":10,"outer":[{"inner":[{"score":2}]}]}), query),
        Ok(None)
    );
}

#[test]
fn distinct_rows_keep_missing_null_and_empty_separate_then_sort_stably() {
    let rows = vec![
        json!({"id":"missing-first","x":2}),
        json!({"id":"missing-duplicate","x":9}),
        json!({"k":null,"id":"null","x":2}),
        json!({"k":[],"id":"empty","x":1}),
        json!({"k":1,"id":"tie-first","x":2,"y":1}),
        json!({"k":2,"id":"tie-second","x":2,"y":1}),
    ];
    let expected: Vec<_> = [4, 5, 0, 2, 3]
        .into_iter()
        .map(|i| rows[i].clone())
        .collect();
    assert_eq!(
        selection(
            rows,
            json!({"distinct":["k"],"orderBy":[{"field":"x","desc":true},{"field":"y","desc":true}]})
        ),
        Ok(expected)
    );
}

#[test]
fn grouping_aggregates_and_orders_by_dotted_keys_and_aliases() {
    let rows = vec![
        json!({"entity":{"name":"b"},"n":2}),
        json!({"entity":{"name":"b"},"n":2.0}),
        json!({"entity":{"name":"b"},"n":4}),
        json!({"entity":{"name":"b"},"n":null}),
        json!({"entity":{"name":"a"},"n":3}),
        json!({"n":0}),
        json!({"entity":{"name":null}}),
    ];
    let plan = json!({
        "filter":{"or":[{"field":"n","op":"ne","value":3},{"field":"entity.name","op":"eq","value":null}]},
        "groupBy":["entity.name"],"aggregates":[
            {"op":"COUNT","as":"all"}, {"op":"COUNT","field":"n","distinct":true,"as":"unique"},
            {"op":"SUM","field":"n","distinct":true,"as":"sum"}, {"op":"AVG","field":"n","as":"avg"},
            {"op":"MIN","field":"n","as":"min"}, {"op":"MAX","field":"n","as":"max"},
            {"op":"DISTINCT","field":"n","as":"values"}
        ], "orderBy":[{"field":"unique"},{"field":"entity.name"}]
    });
    assert_eq!(
        selection(rows, plan),
        Ok(vec![
            json!({"entity":{"name":null},"all":1,"unique":0,"sum":null,"avg":null,"min":null,"max":null,"values":[]}),
            json!({"all":1,"unique":1,"sum":0,"avg":0,"min":0,"max":0,"values":[0]}),
            json!({"entity":{"name":"b"},"all":4,"unique":2,"sum":6,"avg":8.0/3.0,"min":2,"max":4,"values":[2,4]}),
        ])
    );
}

#[test]
fn empty_global_aggregate_has_one_row_but_empty_grouping_has_none() {
    assert_eq!(
        selection(
            vec![],
            json!({"aggregates":[{"op":"COUNT","as":"n"},{"op":"AVG","field":"x","as":"avg"}]})
        ),
        Ok(vec![json!({"n":0,"avg":null})])
    );
    assert_eq!(selection(vec![], json!({"groupBy":["name"]})), Ok(vec![]));
}

#[test]
fn large_integers_order_exactly_against_floats_and_other_integers() {
    let lower = json!({"v":9_007_199_254_740_992.0});
    let higher = json!({"v":9_007_199_254_740_993_u64});
    let max = json!({"v":u64::MAX});
    let above_max = json!({"v":18_446_744_073_709_551_616.0_f64});
    assert_eq!(
        selection(
            vec![
                above_max.clone(),
                max.clone(),
                higher.clone(),
                lower.clone()
            ],
            json!({"orderBy":[{"field":"v"}]})
        ),
        Ok(vec![lower, higher, max, above_max])
    );
    assert_eq!(
        matches_row(json!({"v":-1}), json!({"field":"v","op":"gt","value":-1.5})),
        Ok(Some(true))
    );
}

#[test]
fn numeric_aggregates_do_not_wrap_or_overflow_intermediate_averages() {
    let sum = json!({"aggregates":[{"op":"SUM","field":"v","as":"total"}]});
    let avg = json!({"aggregates":[{"op":"AVG","field":"v","as":"avg"}]});
    let integers = vec![json!({"v":u64::MAX}), json!({"v":u64::MAX})];
    assert!(selection(integers.clone(), sum.clone()).is_err());
    assert_eq!(
        selection(integers, avg.clone()),
        Ok(vec![json!({"avg":u64::MAX})])
    );
    let floats = vec![json!({"v":f64::MAX}), json!({"v":f64::MAX})];
    assert!(selection(floats.clone(), sum.clone()).is_err());
    assert_eq!(selection(floats, avg), Ok(vec![json!({"avg":f64::MAX})]));
    assert_eq!(
        selection(
            vec![json!({"v":1e16}), json!({"v":1.0}), json!({"v":-1e16})],
            sum.clone()
        ),
        Ok(vec![json!({"total":1.0})])
    );
    assert_eq!(
        selection(
            vec![
                json!({"v":9_007_199_254_740_993_i64}),
                json!({"v":-9_007_199_254_740_992.0})
            ],
            sum
        ),
        Ok(vec![json!({"total":1.0})])
    );
}

#[test]
fn malformed_plans_fail_without_rows_or_in_short_circuited_branches() {
    let invalid = [
        json!({"groupBy":["nested.key","nested"]}),
        json!({"groupBy":["nested.key"],"aggregates":[{"op":"COUNT","as":"nested"}]}),
        json!({"aggregates":[{"op":"COUNT","as":"x"},{"op":"DISTINCT","field":"y","as":"x"}]}),
        json!({"aggregates":[{"op":"COUNT","distinct":true,"as":"n"}]}),
        json!({"aggregates":[{"op":"COUNT","as":"nested.key"}]}),
        json!({"orderBy":[{"field":"a..b"}]}),
        json!({"orderBy":[{"field":"a","desc":"true"}]}),
        json!({"filter":{"exists":"fuzz","where":{"field":"n","op":"eq","value":0,"otherField":"$parent.n"}}}),
        json!({"filter":{"field":"a","op":"eq","otherField":"$parent.n"}}),
        json!({"filter":{"or":[{"exists":"fuzz"},{"notExists":"other","where":null}]}}),
    ];
    for plan in invalid {
        let mut budget = BUDGET;
        assert!(validate(&plan, &mut budget).is_err(), "{plan}");
        assert!(selection(vec![], plan).is_err());
    }
}

#[test]
fn depth_work_and_copying_consume_bounds() -> Result<(), String> {
    let mut predicate = json!({"exists":"fuzz"});
    for _ in 0..32 {
        predicate = json!({"not":predicate});
    }
    let mut budget = BUDGET;
    assert!(validate(&json!({"filter":predicate}), &mut budget).is_err());
    let relation = Value::Array((0..100).map(|_| json!({"score":0})).collect());
    let row = json!({"fuzz":relation});
    let exists = json!({"exists":"fuzz","where":{"field":"score","op":"gt","value":0}});
    assert!(matches(&row, &exists, &mut 130).is_err());
    let large = json!({"k":"x".repeat(500)});
    let grouping = json!({"groupBy":["k"]});
    let mut budget = 100;
    validate(&grouping, &mut budget)?;
    assert!(select(vec![large], &grouping, &mut budget).is_err());
    Ok(())
}
