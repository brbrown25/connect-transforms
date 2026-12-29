# Getting Started

## Install

Connect workers need the plugin JAR, which contains the transforms and their dependencies.

=== "Docker"

    From version 0.2.0 on, each release publishes a Confluent Kafka Connect image with the plugin, for amd64 and
    arm64:

    ```bash
    docker pull ghcr.io/brbrown25/connect-transforms:latest
    ```

    For production, use a version tag instead of `latest`. The versions are on the
    [releases page](https://github.com/brbrown25/connect-transforms/releases).

=== "Plugin JAR"

    1. Download `connect-transforms-<version>-connect-plugin.jar` from the
       [releases page](https://github.com/brbrown25/connect-transforms/releases). Releases have it from 0.2.0 on.
    2. Put it in its own directory below the `plugin.path` of every Connect worker, such as
       `/usr/share/java/connect-transforms/`.
    3. Restart the workers.

=== "From source"

    You need JDK 17 and Gradle.

    ```bash
    git clone https://github.com/brbrown25/connect-transforms.git
    cd connect-transforms
    gradle connectPluginJar
    ```

    The JAR is `build/libs/connect-transforms-<version>-connect-plugin.jar`. Install it like a downloaded one.

## Add it to a connector

Add these lines to the configuration of a source or sink connector. They write the field `payload` as JSON to a new
field, `payload_json`:

```properties
transforms=toJson
transforms.toJson.type=com.bbrownsound.kafka.connect.transforms.StructToJson$Value
transforms.toJson.field.mappings=payload:payload_json
```

`toJson` is a name of your choice. For the REST API, the same settings are JSON:

```json
{
  "transforms": "toJson",
  "transforms.toJson.type": "com.bbrownsound.kafka.connect.transforms.StructToJson$Value",
  "transforms.toJson.field.mappings": "payload:payload_json"
}
```

!!! tip "In a shell, quote the class name"
    `$Value` and `$Key` are part of the class name. Inside double quotes, a shell replaces them with nothing.

See [StructToJson](transforms/struct-to-json.md) for what it does with each kind of value.

## Use it as a library

From version 0.2.0 on, the transforms are on Maven Central too, for tests or for your own plugin:

<!-- x-release-please-start-version -->

=== "Gradle"

    ```groovy
    implementation 'com.bbrownsound:connect-transforms:0.2.0'
    ```

=== "Maven"

    ```xml
    <dependency>
        <groupId>com.bbrownsound</groupId>
        <artifactId>connect-transforms</artifactId>
        <version>0.2.0</version>
    </dependency>
    ```

<!-- x-release-please-end-version -->

### Snapshots

Each push to `main` that passes CI publishes a snapshot, versioned `X.Y.Z-<short-sha>-SNAPSHOT`. The
[Publish Snapshot workflow](https://github.com/brbrown25/connect-transforms/actions/workflows/publish-snapshot.yml)
shows the versions.

```groovy
repositories {
    maven {
        url = uri("https://central.sonatype.com/repository/maven-snapshots/")
    }
}
```
