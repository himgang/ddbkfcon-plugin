/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.himgang.ddbkfcon.connector;

import org.apache.kafka.connect.connector.Task;

/** The public connector. {@link ConfiguredSource} has all of its behaviour, which tests share. */
public final class DdbSourceConnector extends ConfiguredSource {
    @Override public Class<? extends Task> taskClass() { return DdbSourceTask.class; }
}
