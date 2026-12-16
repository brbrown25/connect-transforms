# Security Policy

## Reporting a vulnerability

Please report vulnerabilities privately through [GitHub's private vulnerability reporting](https://github.com/brbrown25/connect-transforms/security/advisories/new), not as a public issue, pull request or discussion.

Include:

- the affected version, and whether you use the library JAR or the Connect plugin (`-connect-plugin`) JAR,
- your Kafka Connect version and the converter in use (Protobuf, Avro, JSON Schema),
- how to reproduce it, ideally with the transform config and a record that triggers it,
- what an attacker gains: for example reading data they should not, or crashing or stalling a Connect task with a crafted record.

You should get an acknowledgement within a week. This is a small project maintained in spare time, so there is no guaranteed fix timeline, but confirmed reports are prioritised over other work and you will be kept informed through the advisory.

Please do not report a vulnerability you have not reproduced. A model's or scanner's reading of the code is not a report; see the [AI usage policy](AI_POLICY.md).

## Supported versions

Security fixes go into the next release from `main`. Only the latest release is supported; there is no commitment to patch earlier ones.

## Scope

In scope: the code in this repository and the artifacts published from it (`com.bbrownsound:connect-transforms` and the `-connect-plugin` JAR).

Vulnerabilities in a bundled dependency (Jackson, log4j and others declared in `build.gradle`) are in scope when this project needs to act, typically by releasing a build with a fixed version. If the flaw is in the dependency itself, please also report it to that project.

Out of scope: Apache Kafka and Kafka Connect themselves, Confluent Schema Registry, and misconfiguration of a deployment, such as a Connect cluster exposed without authentication.
