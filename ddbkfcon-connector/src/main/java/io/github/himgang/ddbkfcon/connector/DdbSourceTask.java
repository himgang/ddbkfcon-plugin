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

import io.github.himgang.ddbkfcon.connector.DdbSourceConnector.Lifecycle;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.Property;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

/** A task that cannot start or poll until safe checkpointing exists. */
public final class DdbSourceTask extends SourceTask {
    private final SyntheticFixedSlotRuntime runtime;
    private final Lifecycle lifecycle = new Lifecycle();

    public DdbSourceTask() {
        runtime = null;
    }

    DdbSourceTask(SyntheticFixedSlotRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime);
    }

    @Override
    public void start(Map<String, String> properties) {
        if (runtime == null) throw new ConnectException(DdbSourceConnector.NOT_IMPLEMENTED);
        var pending = lifecycle.begin();
        try {
            var config = Map.copyOf(properties);
            SyntheticFixedSlotRuntime.checked(() -> {
                checkFixedSlotTaskConfig(runtime.assignedSlot(), FixedSlotAlphaBoundary.properties(config),
                        runtime.deployment().current());
                return null;
            });
            lifecycle.complete(pending, config);
        } finally {
            lifecycle.cancel(pending);
        }
    }

    /** Config-only check. The assigned index must come from the trusted worker, not the payload. */
    void checkFixedSlotTaskConfig(int assignedSlot, List<Property> actual,
            FixedSlotAlphaBoundary.Evidence trusted) {
        FixedSlotAlphaBoundary.admit(assignedSlot, actual, trusted);
    }

    @Override
    public List<SourceRecord> poll() {
        var started = lifecycle.started();
        var prepared = SyntheticFixedSlotRuntime.checked(() -> {
            var trusted = runtime.deployment().current();
            checkFixedSlotTaskConfig(runtime.assignedSlot(), FixedSlotAlphaBoundary.properties(started.config()),
                    trusted);
            return runtime.prepare(trusted.manifest());
        });
        // The atomic identity check is the reader-entry linearization point against stop/start.
        // An admitted callback may run after stop; stop never waits for it or holds a callback lock.
        lifecycle.requireCurrent(started);
        var records = prepared.poll();
        lifecycle.requireCurrent(started);
        return records;
    }

    @Override
    public void stop() {
        lifecycle.stop();
    }

    @Override
    public String version() {
        return "0.1.0-SNAPSHOT";
    }
}
