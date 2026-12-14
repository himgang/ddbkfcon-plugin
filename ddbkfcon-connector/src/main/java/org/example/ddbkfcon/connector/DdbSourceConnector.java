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
package org.example.ddbkfcon.connector;

import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceConnector;

/** Discoverable foundation that refuses to run until delivery is safe. */
public final class DdbSourceConnector extends SourceConnector {
    static final String NOT_IMPLEMENTED = "KCL/Connect coordination and checkpointing are not implemented; "
            + "the source connector cannot run safely";

    @Override
    public void start(Map<String, String> properties) {
        throw new ConnectException(NOT_IMPLEMENTED);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return DdbSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        throw new ConnectException(NOT_IMPLEMENTED);
    }

    @Override
    public void stop() {
        // No resources are acquired while this connector is disabled.
    }

    @Override
    public ConfigDef config() {
        return SourceConfig.configDef();
    }

    @Override
    public String version() {
        return "0.1.0-SNAPSHOT";
    }
}
