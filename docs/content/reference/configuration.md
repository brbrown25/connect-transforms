# Configuration

Every option goes below the name you gave the transform, such as `transforms.toJson.field.mappings`.

## StructToJson

### `field.mappings`

The fields to convert, as a comma-separated list of `input_field:output_field`.

- Type: string
- Default: none, required
- Importance: high

If the output is the same as the input, as in `payload:payload`, the JSON replaces the field. Spaces around names are
ignored. A name cannot contain a comma, and an input name cannot contain a colon.

The connector is rejected if the list is empty, or if a mapping has no colon or an empty name.

### `skip.missing.or.null`

Whether to skip a mapping when its input field is missing or null, instead of failing.

- Type: boolean
- Default: `false`
- Importance: medium

See [Missing fields, nulls and tombstones](../transforms/struct-to-json.md#missing-fields-nulls-and-tombstones).
