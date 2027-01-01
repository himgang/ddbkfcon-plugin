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
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;

/** Discoverable foundation that refuses to run until delivery is safe. */
public final class DdbSourceConnector extends SourceConnector {
    static final String NOT_IMPLEMENTED = "KCL/Connect coordination and checkpointing are not implemented; "
            + "the source connector cannot run safely";

    private final SyntheticFixedSlotRuntime.DeploymentEvidence deploymentEvidence;
    private final Lifecycle lifecycle = new Lifecycle();

    public DdbSourceConnector() {
        deploymentEvidence = null;
    }

    DdbSourceConnector(SyntheticFixedSlotRuntime.DeploymentEvidence deploymentEvidence) {
        this.deploymentEvidence = Objects.requireNonNull(deploymentEvidence);
    }

    @Override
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

    @Override
    public Class<? extends Task> taskClass() {
        return DdbSourceTask.class;
    }

    @Override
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

    /** Only the injected fixed-slot path emits checkpoint batches; the public connector claims nothing. */
    @Override
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> properties) {
        return deploymentEvidence == null ? ExactlyOnceSupport.UNSUPPORTED : ExactlyOnceSupport.SUPPORTED;
    }

    @Override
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

    @Override
    public ConfigDef config() {
        return SourceConfig.configDef();
    }

    @Override
    public String version() {
        return "0.1.0-SNAPSHOT";
    }
}
