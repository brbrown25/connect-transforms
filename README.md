# Custom Kafka Connect Transforms

[![Maven Central](https://img.shields.io/maven-central/v/com.bbrownsound/connect-transforms)](https://central.sonatype.com/artifact/com.bbrownsound/connect-transforms)
[![Snapshots](https://img.shields.io/badge/snapshots-Sonatype%20Central-green)](https://central.sonatype.com/repository/maven-snapshots/)
[![CI](https://github.com/brbrown25/connect-transforms/actions/workflows/ci.yml/badge.svg)](https://github.com/brbrown25/connect-transforms/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/brbrown25/connect-transforms/branch/main/graph/badge.svg)](https://codecov.io/gh/brbrown25/connect-transforms)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![GitHub release](https://img.shields.io/github/v/release/brbrown25/connect-transforms)](https://github.com/brbrown25/connect-transforms/releases)

A collection of Single Message Transformations (SMTs) for Apache Kafka Connect.

## Transformations

### `StructToJson`

This transformation converts a Struct field into a JSON string. It works with all major schema formats supported by Kafka Connect:

- **Protobuf** (via Confluent ProtobufConverter)
- **Avro** (via Confluent AvroConverter)
- **JSON Schema** (via Confluent JsonSchemaConverter)

The transformation:

- Expects the record to have a `STRUCT` type field (when schema is present) or a `Map` field (schemaless)
- Converts one or more specified fields to valid JSON strings in a single pass
- Preserves the original structure of nested objects, arrays, and maps
- Produces JSON that can be round-tripped (parsed back to the original structure)
- Handles all primitive types, enums, unions/nullable fields, logical types, and complex nested structures

Exists in two variants:

- `com.bbrownsound.kafka.connect.transforms.StructToJson$Key` - works on keys
- `com.bbrownsound.kafka.connect.transforms.StructToJson$Value` - works on values

#### Configuration

| Name | Type | Default | Description |
|------|------|---------|-------------|
| `field.mappings` | String | (required) | Comma-separated list of `input_field:output_field` pairs. Each listed input field (Struct) is converted to a JSON string and written to the corresponding output field. Example: `payload:payload_json,meta:meta_json`. If output equals input (e.g. `payload:payload`), the field is replaced in place. |
| `skip.missing.or.null` | Boolean | false | If true, a mapping whose input field is missing or null is skipped (other mappings in the same config still apply). If false, a DataException is thrown. |

#### Example Configuration

**Basic usage - replace field with JSON string:**

```properties
transforms=StructToJson
transforms.StructToJson.type=com.bbrownsound.kafka.connect.transforms.StructToJson$Value
transforms.StructToJson.field.mappings=payload:payload
```

**Convert to a different output field:**

```properties
transforms=StructToJson
transforms.StructToJson.type=com.bbrownsound.kafka.connect.transforms.StructToJson$Value
transforms.StructToJson.field.mappings=payload:payload_json
```

**Convert multiple fields in one pass:**

```properties
transforms=StructToJson
transforms.StructToJson.type=com.bbrownsound.kafka.connect.transforms.StructToJson$Value
transforms.StructToJson.field.mappings=payload:payload_json,meta:meta_json
```

**Skip mappings with missing or null fields:**

```properties
transforms=StructToJson
transforms.StructToJson.type=com.bbrownsound.kafka.connect.transforms.StructToJson$Value
transforms.StructToJson.field.mappings=payload:payload_json
transforms.StructToJson.skip.missing.or.null=true
```

### Schema Format Support

#### Protobuf

Works with protobuf messages converted by `ProtobufConverter`. Supports:
- All scalar types (int32, int64, float, double, bool, string, bytes, etc.)
- Nested messages
- Repeated fields (arrays)
- Map fields
- Enums (serialized as strings)
- Oneof fields

#### Avro

Works with Avro records converted by `AvroConverter`. Supports:
- All Avro primitive types (null, boolean, int, long, float, double, bytes, string)
- Records (nested structures)
- Arrays and Maps
- Enums
- Fixed types
- Union types (nullable fields)
- Logical types (date, time, timestamp, decimal, uuid)

#### JSON Schema

Works with JSON Schema validated records converted by `JsonSchemaConverter`. Supports:
- All JSON types (object, array, string, number, boolean, null)
- Nested objects with `$ref` references
- Arrays of objects and primitives
- `additionalProperties` (maps)
- Nullable types (`oneOf` with null)
- Format annotations (date-time, email, uri, uuid, etc.)

### Example: Protobuf to JSON

If you have a protobuf message like:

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

And your Kafka Connect record value has the structure:

```json
{
  "metadata": { "version": 1 },
  "order": {
    "order_id": "ORD-001",
    "items": [
      { "sku": "SKU-001", "quantity": 2 },
      { "sku": "SKU-002", "quantity": 1 }
    ]
  }
}
```

Using this transformation with `field.mappings=order:order`, the output would be:

```json
{
  "metadata": { "version": 1 },
  "order": "{\"order_id\":\"ORD-001\",\"items\":[{\"sku\":\"SKU-001\",\"quantity\":2},{\"sku\":\"SKU-002\",\"quantity\":1}]}"
}
```

The JSON string in the `order` field is valid JSON that can be parsed by downstream systems.

## Building

```bash
./gradlew build
```

## Testing

### Unit Tests

```bash
./gradlew test
```

### Integration Tests

Integration tests use Testcontainers to spin up real Kafka, Schema Registry, and Kafka Connect instances. Docker must be running.

```bash
./gradlew integrationTest
```

### All Tests

```bash
./gradlew test integrationTest
```

### Test Coverage

The project includes comprehensive tests organized into:

**Unit Tests (`StructToJsonTest` - 41 tests):**
- Configuration validation
- Schema-based transformations (simple, nested, arrays, maps, all primitive types)
- Schemaless transformations
- Key and Value transformation variants
- Null/missing field handling
- JSON validity and round-trip verification
- Unicode and special character handling
- Schema caching
- Protobuf-like structure tests

**Protobuf Integration Tests (`StructToJsonProtobufIntegrationTest` - 13 tests):**
- Uses actual protobuf messages defined in `src/test/proto/test_messages.proto`
- Tests with `SimpleMessage`, `Person`, `Order`, `UserEvent`, `UserPreferences`, `AllTypesMessage`
- Verifies nested messages, repeated fields, map fields, enums
- All scalar protobuf types
- Round-trip validation
- Empty/default value handling

**Avro Integration Tests (`StructToJsonAvroIntegrationTest` - 10 tests):**
- Uses Avro schemas defined in `src/test/resources/avro/*.avsc`
- Tests with `SimpleRecord`, `Person`, `Order`, `UserPreferences`, `NullableRecord`, `AllTypesRecord`
- Verifies nested records, arrays, maps, enums, fixed types
- Union types (nullable fields)
- All Avro primitive types
- Round-trip validation with special characters and Unicode

**JSON Schema Integration Tests (`StructToJsonSchemaIntegrationTest` - 12 tests):**
- Simulates JSON Schema structures as produced by `JsonSchemaConverter`
- Tests with nested objects, `$ref` references, arrays, maps
- `additionalProperties` handling
- Nullable types
- Format annotations (email, uri, date-time, uuid)
- Complex deeply nested structures
- Round-trip validation

**End-to-End Integration Tests (Testcontainers):**

Located in `src/integration-test/java/`:

- `StructToJsonEmbeddedConnectTest` - Tests with real Kafka and Schema Registry
  - Full Avro serialization/deserialization cycle
  - Deeply nested structure transformation
  - Special characters and Unicode handling
  - Round-trip JSON integrity verification

## Installation

### From Maven Central

Add the dependency to your build configuration:

**Gradle:**
<!-- x-release-please-start-version -->
```groovy
repositories {
    mavenCentral()
}

dependencies {
    implementation 'com.bbrownsound:connect-transforms:0.1.0'
}
```
<!-- x-release-please-end-version -->

**Maven:**
<!-- x-release-please-start-version -->
```xml
<dependency>
    <groupId>com.bbrownsound</groupId>
    <artifactId>connect-transforms</artifactId>
    <version>0.1.0</version>
</dependency>
```
<!-- x-release-please-end-version -->

### From Sonatype Snapshots

Every push to `main` that passes CI publishes a snapshot build, versioned `X.Y.Z-<short-sha>-SNAPSHOT` (the next unreleased patch, qualified by the commit it was built from). Useful to try unreleased fixes without waiting for a release.

```groovy
repositories {
    maven {
        url = uri("https://central.sonatype.com/repository/maven-snapshots/")
    }
}

dependencies {
    implementation 'com.bbrownsound:connect-transforms:0.1.1-abc1234-SNAPSHOT' // see Actions tab for the current snapshot version
}
```

### From Source

1. Build the project:
   ```bash
   ./gradlew build
   ```

2. Copy the plugin JAR file to your Kafka Connect plugins directory:
   ```bash
   cp build/libs/connect-transforms-*-connect-plugin.jar /path/to/kafka/connect/plugins/
   ```

3. Restart Kafka Connect to load the new transformation.

### Docker Image

From version 0.2.0 on, each release publishes an image with Kafka Connect and this transformation, for amd64 and arm64:

```bash
docker pull ghcr.io/brbrown25/connect-transforms:latest
```

Or use a specific version:
<!-- x-release-please-start-version -->
```bash
docker pull ghcr.io/brbrown25/connect-transforms:0.2.0
```
<!-- x-release-please-end-version -->

## CI/CD

This project uses GitHub Actions for continuous integration and deployment:

### Workflows

| Workflow | Trigger | Description |
|----------|---------|-------------|
| **CI** | Push to main, PRs | Runs unit tests, integration tests, coverage reports |
| **PR Checks** | Pull requests | Checkstyle, dependency review, multi-JDK testing |
| **Release Please** | Push to main | Maintains a release pull request from Conventional Commits; merging it tags and creates the GitHub Release |
| **Release** | Tag push (`v*`) | Builds, signs and publishes to Maven Central, then attaches JARs to the GitHub Release and pushes the Docker image |
| **Docker** | PRs that change the image, releases | Builds the Kafka Connect image and checks that Connect finds the plugin; a release pushes it to `ghcr.io` |

### Creating a Release

Releases are driven by [release-please](https://github.com/googleapis/release-please): merging its release pull request **is** the release. Maintainers do not tag by hand or publish from a local machine.

1. Land changes on `main` with [Conventional Commit](https://www.conventionalcommits.org/) messages (`fix:`, `feat:`, `feat!:`/`BREAKING CHANGE:`, etc.) — these decide the next version.
2. Open [pull requests](https://github.com/brbrown25/connect-transforms/pulls) and find the one titled `chore(release): X.Y.Z`, opened by the release bot.
3. Review the `CHANGELOG.md` diff — it is the release notes.
4. Merge it.
5. The `Release Please` workflow creates tag `vX.Y.Z` and the GitHub Release. The tag push then triggers the `Release` workflow, which runs the full test suite, signs and publishes the library, sources and javadoc JARs to Maven Central, attaches the connect-plugin JAR (and the others) to the GitHub Release, and pushes the Docker image.

See [docs/RELEASING.md](docs/RELEASING.md) for the full process, the required secrets, and the hand-pushed-tag fallback.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full guide, including build/test commands and pull request expectations. Short version:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Make your changes
4. Run tests (`make test` / `make integration-test`)
5. Commit your changes (`git commit -m 'Add amazing feature'`)
6. Push to the branch (`git push origin feature/amazing-feature`)
7. Open a Pull Request

AI-assisted contributions are welcome under the terms of [AI_POLICY.md](AI_POLICY.md).

## License

This project is licensed under the Apache License, Version 2.0.

## Trademarks

Apache Kafka and Apache Kafka Connect are either registered trademarks or trademarks of the Apache Software Foundation in the United States and/or other countries.
