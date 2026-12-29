# StructToJson

Converts one or more fields of a record to JSON strings, in one pass.

| Class | Works on |
| --- | --- |
| `com.bbrownsound.kafka.connect.transforms.StructToJson$Value` | Record values |
| `com.bbrownsound.kafka.connect.transforms.StructToJson$Key` | Record keys |

The options are in the [configuration reference](../reference/configuration.md#structtojson).

## Examples

**Replace a field with its JSON:**

```properties
transforms=toJson
transforms.toJson.type=com.bbrownsound.kafka.connect.transforms.StructToJson$Value
transforms.toJson.field.mappings=payload:payload
```

**Keep the field, and write the JSON to a new one:**

```properties
transforms.toJson.field.mappings=payload:payload_json
```

**Convert several fields:**

```properties
transforms.toJson.field.mappings=payload:payload_json,meta:meta_json
```

**Accept records without the field:**

```properties
transforms.toJson.field.mappings=payload:payload_json
transforms.toJson.skip.missing.or.null=true
```

## What it does with a record

- With a schema, the record has to be a `Struct`. Without one, it has to be a map.
- Only top-level fields can be converted. `order.items` is read as a field with that name, not as a path.
- A field does not have to be a struct. Arrays, maps and single values are converted too.
- With a schema, the output field is an optional string. For Protobuf, a replaced field keeps its field number, and a
  new field gets the next free one.

!!! warning "Choose an output name that the record does not use yet"
    If another field already has the output name, it keeps its schema. A string field is overwritten, and any other
    type makes the transform fail.

## Missing fields, nulls and tombstones

| Case | Default | With `skip.missing.or.null=true` |
| --- | --- | --- |
| The field does not exist | `DataException` | The mapping is skipped |
| The field is null | `DataException` | The mapping is skipped |
| The whole key or value is null, such as a tombstone | `DataException` | The record passes unchanged |

Other mappings still apply when one is skipped. An exception stops the task, unless the connector sets
`errors.tolerance=all`.

!!! tip "Topics with tombstones"
    Compacted topics and change data capture usually have records with a null value. Set `skip.missing.or.null=true`
    for those.

## How values look in the JSON

| Connect type | JSON |
| --- | --- |
| Integers, floats, booleans, strings | The same value |
| Struct, map | Object |
| Array | Array |
| Bytes | Base64 string |
| `Decimal` | Number with its scale, such as `12.30` |
| `Date`, `Time`, `Timestamp` | Milliseconds since 1970-01-01 UTC, as a number |
| Null | `null` |

The order of the keys in an object is not defined, so do not compare the JSON as text.

## Converters

The transform sees Connect data, so it works with any converter. It is tested with these:

=== "Protobuf"

    With `ProtobufConverter`: scalar types, nested messages, repeated fields, maps and enums. Enums become strings.

=== "Avro"

    With `AvroConverter`: primitive types, records, arrays, maps, enums, fixed, and unions with null.

=== "JSON Schema"

    With the structures that `JsonSchemaConverter` produces: nested objects, `$ref`, arrays, `additionalProperties`
    and nullable types.

## Example: a Protobuf message

```protobuf
message Order {
  string order_id = 1;
  repeated Item items = 2;

  message Item {
    string sku = 1;
    int32 quantity = 2;
  }
}
```

With an `Order` in the field `order`, `field.mappings=order:order` turns this record:

```json
{
  "metadata": { "version": 1 },
  "order": {
    "order_id": "ORD-001",
    "items": [{ "sku": "SKU-001", "quantity": 2 }]
  }
}
```

into this one:

```json
{
  "metadata": { "version": 1 },
  "order": "{\"order_id\":\"ORD-001\",\"items\":[{\"sku\":\"SKU-001\",\"quantity\":2}]}"
}
```
