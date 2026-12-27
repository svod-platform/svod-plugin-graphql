# svod-plugin-graphql

Dynamic GraphQL schema over the SVOD query registry.

`GraphqlPlugin` adds `POST /graphql`. The schema reflects the connections and query variants available to the user. An error in one branch does not discard successful results from other branches. Requires `svod-plugin-host` and RBAC.

`_join` passes fields from the current row to another query variant. For example, `current { label _join { second { runtime { by_label(label: "label") { connection } } } } }` uses the `label` value from each `current` row. For a composite key, specify the source field for each argument. The host checks types. Variants without arguments are not used in joins. If the row itself contains a `_join` column, it remains a regular column.

The schema includes only permitted connections. The host rechecks permissions before accessing the source. An operation allows up to 64 calls, including nested fields and repeated keys. For `_join`, identical argument sets for the same variant are loaded once per operation. Different keys are sent in batches of up to 16 if the source supports batch queries. For sources without `query_batch`, the host makes one gRPC call per key. For a published dynamic query, the host records each successful result in history for every loaded key. An error returns `null` and `errors` with the field path; no matches return an empty list.

## Nested data and named relations

`inputs` and `fields` in the manifest accept the scalars `"string"`, `"int"`, `"float"`, `"boolean"` and nested types:

```json
{
  "label": "string",
  "details": {
    "object": {
      "items": {"list": {"object": {"name": "string"}}},
      "revision": {"nullable": "int"},
      "note": {"optional": {"nullable": "string"}}
    }
  }
}
```

`nullable` allows `null`, but the field must be present in the JSON. `optional` allows an object field to be omitted. To also accept `null`, wrap it in `nullable`. A list item can be `nullable`, but not `optional`. GraphQL returns missing optional fields as `null`. For input arguments, omission and explicit `null` are validated against the manifest. For published HTTP queries, these same types are described in Swagger.

Add `relations` to a query variant's definition so the client can select a related field without `_join`. Keys in `keys` are the target variant's argument names; values are fields from the source row. Specify all arguments of the target variant; their types must match.

```json
{
  "runtimeInfo": {
    "connection": "local",
    "name": "runtime",
    "variant": "by_label",
    "version": 1,
    "keys": {"label": "label"}
  }
}
```

This `relations` fragment lets you request `runtimeInfo { connection }` in the source row. The field is visible only if the user has access to the target query. Named relations and `_join` share the call limit, batch loading, and per-operation key cache.

## Static source

Implement `StaticQuerySource` and connect `GraphqlSourcesPlugin::new(vec![Arc::new(first), Arc::new(second)])?` together with `GraphqlPlugin`. The plugin checks contracts and name uniqueness on creation. Without `graphql-sources`, only dynamic connections are available.

`id()` sets the name in `connections` and the `queries.execute` permission scope. A dynamic connection with the same name takes precedence. `queries()` describes variants using `svod_plugin_host::Query`; for a static source, `publish` must be `false`. `load` receives validated argument sets for one variant, passed on behalf of the current user. The source returns results in the same order and enforces access restrictions on individual records itself. The example with composite keys, repeated keys, and a batch size limit is exercised in tests `registered_source_batches_composite_keys_and_isolates_errors_and_users` and `batches_are_bounded_and_cached_keys_still_consume_the_operation_budget`.

For a static variant, set `Query.required_permissions` to a list of enabled static module keys or `Vec::new()`. For a dynamic variant, specify your package's keys in the manifest. Without all permissions for the target variant, it will not appear in the schema, including in relations and joins. Execution rechecks permissions before reading data.

## Checking with `runtime_info`

Activate two updated `runtime_info` packages as connections `first` and `second` with the same `label`. Run a query as a user with `queries.execute` permission on both connections:

```graphql
{
  connections {
    first {
      runtime {
        current {
          label
          _join {
            second {
              runtime {
                by_label(label: "label") { connection }
              }
            }
          }
        }
      }
    }
  }
}
```

The joined result contains `connection: "second"`. If you change the `label` of the second connection, `by_label` returns `[]`. The example manifest includes `query_batch: true`: `_join` uses `QueryBatch/QueryMany`, while the regular `current` still calls `Plugin/Query`.

## Multi-connection report

In `POST /api/v1/graphql`, pass `query` and `variables`. The `report` field accepts a plan as a `JSON!` variable. Regular typed `connections` and `_join` queries continue to work. For example, to find rows where the first source confirmed a match and the second returned an empty list:

```json
{
  "query":"query Coverage($plan: JSON!){ report(plan:$plan) }",
  "variables":{"plan":{
    "source":{"connection":"local","name":"runtime","variant":"current","version":1},
    "relations":{
      "checked":{"connection":"local","name":"runtime","variant":"by_label","version":1,"keys":{"label":"label"}},
      "other":{"connection":"second","name":"runtime","variant":"by_label","version":1,"keys":{"label":"label"}}
    },
    "filter":{"and":[
      {"exists":"checked","where":{"field":"label","op":"eq","otherField":"$parent.label"}},
      {"notExists":"other"}
    ]},
    "orderBy":[{"field":"label"},{"field":"pid","desc":true}],
    "first":20
  }}
}
```

`keys` maps an argument of the target query to a path in the source row. For a relation already declared in the manifest, specify its name and `true` in `relations`. Pass constant arguments in `args`. For a source with `items` and `next`, set `page:true`: the server traverses all pages before filtering and grouping the rows. This is independent of the report's own `first` and `after`. To continue, pass `data.report.next` to `after` in the same plan. If the result changes, start from the first page.

`rows` contains the selected rows. Always check `issues`: `path` indicates the problematic location, and `state` distinguishes `error`, `forbidden`, `stale` and `not_loaded`. `[]` means the source was checked and there were no matches. `null` without an error means no value. In a filter, an unknown result does not become true even after `not`. Therefore, `notExists` does not treat a failure as missing data.

- Nested `and`, `or`, `not` combine predicates. `exists` and `notExists` accept a list name and an optional `where`. Inside `where`, the `$parent.` path leads to the parent row. For `eq`, `ne`, `lt`, `lte`, `gt`, `gte`, specify `value` or `otherField`. `isNull` checks for an explicit `null`.
- After filtering, `groupBy` and `aggregates` are applied, followed by `distinct` on paths and `orderBy`. Example: `"groupBy":["label"],"aggregates":[{"op":"COUNT","as":"rows"},{"op":"COUNT","field":"pid","distinct":true,"as":"unique"},{"op":"AVG","field":"uptime","as":"average"}]`. `COUNT` without a field counts rows. `SUM`, `MIN`, `MAX`, and `DISTINCT` are also available for values. `DISTINCT` returns unique non-`null` values, preserving `0` and `false`.
- For a History snapshot, add `sample` to the source with an ID or `"latest"`. This requires `history.read`, current query access, and the same `args`. `maxAgeSeconds` sets the acceptable snapshot age. If no suitable record exists, the live integration is not called. To read a Dataset snapshot, pass `args.snapshot` with a UUID to `records/page` or `links/page`.
- Per-operation limits: 64 KiB body, depth 16, GraphQL complexity 512, up to 64 calls, and a data-processing budget of 100,000 units. Split expensive reports by input arguments. Reducing `first` does not reduce the grouping of source rows.

## Saving and caching

`PUT /api/v1/graphql/saved/{name}` creates a personal query from `query`, `operationName`, `variables`, and an optional `cacheSeconds`. To replace it, pass the returned `revision`. `GET` at the same address returns the definition; the list is available via `GET /api/v1/graphql/saved?limit=20`. For the next page, pass the last name in `after`. `DELETE` requires `?revision=...`. A revision conflict returns `409`.

`POST /api/v1/graphql/saved/{name}/execute` accepts `{}` or `{"variables":{...}}`. Each passed variable replaces the saved value in its entirety. The server validates the current schema and permissions.

Results are not cached by default. For repeated reads, set `cacheSeconds` from 1 to 300 in the request body. The Redis key accounts for the user, role, current permissions, set of connections, and the entire request body. Changes to source data within the TTL may not be visible. For an immediate read, omit `cacheSeconds`. Errors, incomplete reports, and queries with an age limit are not stored. If additional static sources are present, caching is disabled for the whole request because row access rules may depend on the source itself.

## Build

Rust stable, edition 2024, PostgreSQL, `protoc`. Place `svod-kernel` 0.4 with `EventRouter`, `svod-plugin-host`, `svod-plugin-rbac`, `svod-plugin-protocol`, and `svod-plugin-sdk` for gRPC v3 alongside it.

```sh
cargo test --locked
```

Integrating into the application from a sibling directory:

```toml
svod-plugin-graphql = { version = "0.1", path = "../svod-plugin-graphql" }
```

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
