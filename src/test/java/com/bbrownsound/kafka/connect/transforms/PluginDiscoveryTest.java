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

import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.connect.transforms.Transformation;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Tests that Kafka Connect can discover the transforms through {@link ServiceLoader}. */
@DisplayName("Plugin discovery")
class PluginDiscoveryTest {

    @Test
    @DisplayName("ServiceLoader finds both StructToJson variants")
    void serviceLoaderFindsTransforms() {
        final Set<Class<?>> found =
                ServiceLoader.load(Transformation.class).stream()
                        .map(ServiceLoader.Provider::type)
                        .filter(type -> StructToJson.class.isAssignableFrom(type))
                        .collect(Collectors.toSet());

        assertEquals(Set.of(StructToJson.Key.class, StructToJson.Value.class), found);
    }
}
