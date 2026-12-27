# svod-plugin-graphql

Expose a dynamic, permission-filtered GraphQL schema over the SVOD query registry, with cross-connection joins, report plans, saved queries and optional result caching. This is a plugin for an existing SVOD application, not a standalone GraphQL server.

## Integrate

Register the dynamic plugin host and RBAC, then GraphQL in your product's `plugins()` list:

```rust
Box::new(svod_plugin_graphql::GraphqlPlugin),
```

The manifest ID is `graphql` (kernel ^0.4.0; `plugin-host` and `rbac` ^0.1.0); it requires the host Registry and provides the GraphqlExecutor port. Add `GraphqlSourcesPlugin::new(...)` only if you need additional static sources. Saved queries require PostgreSQL at runtime; asynchronous reports require a tracked job provider. Register a Cache provider (such as [Redis](https://github.com/svod-platform/svod-plugin-cache-redis)) only when caching is desired.

## First request

After the product is running, call the API with an authorized authenticated user's credentials. Introspection describes only the connections and query variants visible to that user:

```sh
curl -X POST http://localhost:3000/api/v1/graphql \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"query":"{ __schema { queryType { name } } }"}'
```

Replace the origin and use the authentication mechanism of your product. Query results can contain partial data alongside GraphQL errors; do not treat an HTTP 200 as proof of complete coverage.

## Documentation

- [Query contracts, typed schema, joins, static sources, reporting and caching](docs/guide.md)
- [Dynamic plugin host](https://github.com/svod-platform/svod-plugin-host) for the query manifest and authorization contracts.
- [History](https://github.com/svod-platform/svod-plugin-history) for historical samples.

## Build from source

Use stable Rust (edition 2024) and install native prerequisites (Debian/Ubuntu: `sudo apt-get install libpq-dev protobuf-compiler`). Cargo uses sibling path dependencies, including optional dependencies of transitive manifests. Check out a mutually compatible set of SVOD revisions in the same parent directory:

```sh
for repo in svod-kernel svod-tracing svod-plugin-host svod-plugin-rbac svod-plugin-sdk svod-plugin-protocol svod-plugin-auth svod-plugin-notifications svod-plugin-graphql; do
  git clone "https://github.com/svod-platform/$repo.git"
done
cd svod-plugin-graphql
cargo test --locked
```

Some integration tests are ignored by default because they require a running PostgreSQL instance. To run them, point `SVOD_TEST_DATABASE_URL` at a disposable test database (never your production database) and run `cargo test --locked -- --ignored`.

To add this crate to a sibling product checkout, use:

```toml
svod-plugin-graphql = { version = "0.1", path = "../svod-plugin-graphql" }
```

See the [SVOD platform overview](https://github.com/svod-platform) for the architecture and other modules.

See the [SVOD workspace setup and dependency map](https://github.com/svod-platform/.github/blob/main/docs/workspace.md) for the full source checkout.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
