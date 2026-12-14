# svod-plugin-graphql

Динамическая схема GraphQL поверх реестра запросов СВОД.

`GraphqlPlugin` добавляет `POST /graphql`. Схема отражает доступные пользователю подключения и варианты запросов. Ошибка одной ветви не удаляет успешные результаты других. Нужны `svod-plugin-host` и RBAC.

## Сборка

Rust stable, редакция 2024, PostgreSQL, `protoc`. Рядом с каталогом этого крейта разместите репозитории организации [svod-platform](https://github.com/svod-platform): `svod-kernel` (0.4, ветка `migrate/jiff-diesel-2.4`), `svod-plugin-host`, `svod-plugin-rbac`, `svod-plugin-protocol`, `svod-plugin-sdk`.

```sh
cargo test --locked
```

Подключение в продукте из соседнего каталога:

```toml
svod-plugin-graphql = { version = "0.1", path = "../svod-plugin-graphql" }
```
