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

import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.Property;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;

/** The connector side of the earlier startup, with injected evidence. Only older tests use it. It is not a Connect
 * plugin, so that Connect lists {@link DdbSourceConnector} alone. */
final class FixedSlotConnector {
    static final String NOT_IMPLEMENTED = "KCL/Connect coordination and checkpointing are not implemented; "
            + "the source connector cannot run safely";

    private final SyntheticFixedSlotRuntime.DeploymentEvidence deploymentEvidence;
    private final Lifecycle lifecycle = new Lifecycle();

    public FixedSlotConnector() {
        deploymentEvidence = null;
    }

    FixedSlotConnector(SyntheticFixedSlotRuntime.DeploymentEvidence deploymentEvidence) {
        this.deploymentEvidence = Objects.requireNonNull(deploymentEvidence);
    }

    public void start(Map<String, String> properties) {
        if (deploymentEvidence == null) throw new ConnectException(NOT_IMPLEMENTED);
        var pending = lifecycle.begin();
        try {
            var config = Map.copyOf(properties);
            SyntheticFixedSlotRuntime.checked(() -> {
                var trusted = deploymentEvidence.current();
                if (trusted == null || trusted.seal() == null) throw new ConnectException("Missing synthetic seal");
                return FixedSlotAlphaBoundary.publishedConfigs(trusted.seal().pins().slotCount(),
                        FixedSlotAlphaBoundary.properties(config), trusted);
            });
            lifecycle.complete(pending, config);
        } finally {
            lifecycle.cancel(pending);
        }
    }

    public List<Map<String, String>> taskConfigs(int maxTasks) {
        var started = lifecycle.started();
        var configs = SyntheticFixedSlotRuntime.checked(() -> FixedSlotAlphaBoundary.publishedConfigs(maxTasks,
                FixedSlotAlphaBoundary.properties(started.config()), deploymentEvidence.current()));
        lifecycle.requireCurrent(started);
        return configs;
    }

    /** Pure pre-publication check; lifecycle use requires explicit synthetic injection. */
    List<Map<String, String>> previewFixedSlotTaskConfigs(int maxTasks, List<Property> submitted,
            FixedSlotAlphaBoundary.Evidence trusted) {
        return FixedSlotAlphaBoundary.preview(maxTasks, submitted, trusted);
    }

    /** Only the injected fixed-slot path emits checkpoint batches; without injected evidence nothing is claimed. */
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> properties) {
        return deploymentEvidence == null ? ExactlyOnceSupport.UNSUPPORTED : ExactlyOnceSupport.SUPPORTED;
    }

    public void stop() {
        lifecycle.stop();
    }

    /** Identity of each state is unique, even when the immutable config map is reused. */
    static final class Lifecycle {
        record State(Map<String, String> config) { }

        private final AtomicReference<State> current = new AtomicReference<>();

        State begin() {
            var pending = new State(null);
            current.set(pending);
            return pending;
        }

        void complete(State pending, Map<String, String> config) {
            if (!current.compareAndSet(pending, new State(config))) throw superseded();
        }

        void cancel(State pending) {
            current.compareAndSet(pending, null);
        }

        State started() {
            var state = current.get();
            if (state == null || state.config() == null) throw new ConnectException(NOT_IMPLEMENTED);
            return state;
        }

        void requireCurrent(State state) {
            if (current.get() != state) throw superseded();
        }

        void stop() {
            current.set(null);
        }

        private static ConnectException superseded() {
            return new ConnectException("Synthetic fixed-slot lifecycle stopped or restarted during operation");
        }
    }
}
