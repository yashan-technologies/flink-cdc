/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.sics.flink.connector.yashandb.constant;

import org.apache.flink.annotation.Internal;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/** Sink semantic Enum. */
@Internal
public enum SinkSemantic {
    EXACTLY_ONCE("exactly-once"),
    AT_LEAST_ONCE("at-least-once");

    private final String name;

    private SinkSemantic(String name) {
        this.name = name;
    }

    public String getName() {
        return name;
    }

    public static SinkSemantic fromName(String n) {
        List<SinkSemantic> rs =
                Arrays.stream(SinkSemantic.values())
                        .filter(v -> v.getName().equals(n))
                        .collect(Collectors.toList());
        return rs.isEmpty() ? null : rs.get(0);
    }
}
