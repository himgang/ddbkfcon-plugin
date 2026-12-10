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
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

/** A task that cannot start or poll until safe checkpointing exists. */
public final class DdbSourceTask extends SourceTask {
    @Override
    public void start(Map<String, String> properties) {
        throw new ConnectException(DdbSourceConnector.NOT_IMPLEMENTED);
    }

    @Override
    public List<SourceRecord> poll() {
        throw new ConnectException(DdbSourceConnector.NOT_IMPLEMENTED);
    }

    @Override
    public void stop() {
        // No resources are acquired while this task is disabled.
    }

    @Override
    public String version() {
        return "0.1.0-SNAPSHOT";
    }
}
