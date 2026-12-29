# Kafka Connect image with custom transforms plugin
# Build stage. The JAR is the same on every platform, so it is built once, on the native one.
FROM --platform=$BUILDPLATFORM gradle:9.9-jdk17 AS builder

# Release version, such as 1.2.0. Without it the JAR gets the next -SNAPSHOT version (see build.gradle).
ARG VERSION=""

WORKDIR /app
COPY . .
RUN gradle ${VERSION:+-Pversion="$VERSION"} connectPluginJar -x test --no-daemon

# Runtime stage
FROM confluentinc/cp-kafka-connect:8.4.1

# Copy the plugin JAR to the Connect plugins directory
COPY --from=builder /app/build/libs/*-connect-plugin.jar /usr/share/confluent-hub-components/connect-transforms/

# Set plugin path
ENV CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"

# Labels
LABEL org.opencontainers.image.source="https://github.com/brbrown25/connect-transforms"
LABEL org.opencontainers.image.description="Kafka Connect with StructToJson transformation"
LABEL org.opencontainers.image.licenses="Apache-2.0"
