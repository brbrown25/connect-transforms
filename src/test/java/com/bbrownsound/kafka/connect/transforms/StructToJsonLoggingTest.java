/*
 * Copyright 2026 Brandon Brown
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.bbrownsound.kafka.connect.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Tests that StructToJson does not write to the log at INFO for every record. */
@DisplayName("StructToJson logging")
class StructToJsonLoggingTest extends BaseTransformTest {

    private static final Schema PAYLOAD_SCHEMA =
            SchemaBuilder.struct().optional().field("id", Schema.INT32_SCHEMA).build();
    private static final Schema SCHEMA =
            SchemaBuilder.struct().field("payload", PAYLOAD_SCHEMA).build();

    private final CapturingAppender appender = new CapturingAppender();
    private Logger logger;
    private Level originalLevel;

    @Override
    protected String getTopicName() {
        return "logging-topic";
    }

    @BeforeEach
    void captureLogs() {
        logger = (Logger) LogManager.getLogger(StructToJson.class);
        originalLevel = logger.getLevel();
        logger.setLevel(Level.INFO);
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void restoreLogs() {
        logger.removeAppender(appender);
        logger.setLevel(originalLevel);
        appender.stop();
    }

    @Test
    @DisplayName("transformed and skipped records log nothing at INFO")
    void recordsAreQuietAtInfo() {
        configure(true);
        final Struct payload = new Struct(PAYLOAD_SCHEMA).put("id", 1);

        transform.apply(createRecord(SCHEMA, new Struct(SCHEMA).put("payload", payload)));
        transform.apply(createRecord(null, new HashMap<>(Map.of("payload", Map.of("id", 1)))));
        transform.apply(createRecord(SCHEMA, new Struct(SCHEMA)));
        transform.apply(createRecord(null, new HashMap<>()));
        transform.apply(createRecord(null, nullPayload()));
        transform.apply(createRecord(null, null));

        assertEquals(List.of(), appender.levels);
    }

    @Test
    @DisplayName("a failed record logs one error")
    void failureLogsOneError() {
        configure(false);

        assertThrows(DataException.class, () -> transform.apply(createRecord(null, null)));

        assertEquals(List.of(Level.ERROR), appender.levels);
    }

    @Test
    @DisplayName("a null field in a schemaless record logs one error")
    void nullSchemalessFieldLogsOneError() {
        configure(false);

        final DataException error =
                assertThrows(
                        DataException.class,
                        () -> transform.apply(createRecord(null, nullPayload())));

        assertEquals("Field 'payload' is null", error.getMessage());
        assertEquals(List.of(Level.ERROR), appender.levels);
    }

    private static Map<String, Object> nullPayload() {
        final Map<String, Object> value = new HashMap<>();
        value.put("payload", null);
        return value;
    }

    private void configure(final boolean skipMissingOrNull) {
        transform.configure(
                Map.of(
                        "field.mappings",
                        "payload:payload_json",
                        "skip.missing.or.null",
                        skipMissingOrNull));
        appender.levels.clear();
    }

    private static final class CapturingAppender extends AbstractAppender {

        private final List<Level> levels = new CopyOnWriteArrayList<>();

        private CapturingAppender() {
            super("capture", null, null, true, Property.EMPTY_ARRAY);
        }

        @Override
        public void append(final LogEvent event) {
            levels.add(event.getLevel());
        }
    }
}
