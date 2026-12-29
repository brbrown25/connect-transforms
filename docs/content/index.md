# connect-transforms

Single Message Transforms (SMTs) for Apache Kafka Connect.

| Transform | What it does |
| --- | --- |
| [`StructToJson`](transforms/struct-to-json.md) | Turns one or more fields of a record into JSON strings |

Use `StructToJson` when a record has nested data, but the system behind the connector only takes flat columns or
text. It works with Protobuf, Avro, JSON Schema and schemaless records, on keys and on values.

A record like this:

```json
{ "id": 1, "order": { "sku": "SKU-001", "quantity": 2 } }
```

becomes this, with `field.mappings=order:order_json`:

```json
{
  "id": 1,
  "order": { "sku": "SKU-001", "quantity": 2 },
  "order_json": "{\"sku\":\"SKU-001\",\"quantity\":2}"
}
```

[Get started](getting-started.md){ .md-button .md-button--primary }
[Configuration](reference/configuration.md){ .md-button }
