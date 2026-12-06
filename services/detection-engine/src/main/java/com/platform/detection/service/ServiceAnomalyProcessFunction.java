package com.platform.detection.service;

import java.time.Duration;
import java.util.Optional;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Keyed detector state for one series key.
 *
 * <p>State is a bounded sample window plus EWMA. It expires after 24 idle hours
 * and the emission cooldown prevents a single spike from producing a burst of
 * duplicate anomaly events.</p>
 */
public final class ServiceAnomalyProcessFunction
        extends KeyedProcessFunction<String, ServiceMetric, ServiceAnomaly> {
    private static final long serialVersionUID = 1L;
    private static final long STATE_TTL_HOURS = 24L;

    private final ServiceAnomalyDetector.Config detectorConfig;
    private final long cooldownMs;
    private transient ValueState<ServiceAnomalyState> series;
    private transient ValueState<Long> lastEmittedAt;

    public ServiceAnomalyProcessFunction(
            ServiceAnomalyDetector.Config detectorConfig, long cooldownMs) {
        if (cooldownMs < 0 || cooldownMs > 24 * 3_600_000L) {
            throw new IllegalArgumentException("cooldownMs must be 0-24h");
        }
        this.detectorConfig = detectorConfig;
        this.cooldownMs = cooldownMs;
    }

    @Override
    public void open(OpenContext openContext) {
        StateTtlConfig ttl = StateTtlConfig
                .newBuilder(Duration.ofHours(STATE_TTL_HOURS))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();
        ValueStateDescriptor<ServiceAnomalyState> descriptor = new ValueStateDescriptor<>(
                "service-anomaly-state", TypeInformation.of(ServiceAnomalyState.class));
        descriptor.enableTimeToLive(ttl);
        series = getRuntimeContext().getState(descriptor);
        ValueStateDescriptor<Long> lastDescriptor =
                new ValueStateDescriptor<>("service-anomaly-last-emitted", Long.class);
        lastDescriptor.enableTimeToLive(ttl);
        lastEmittedAt = getRuntimeContext().getState(lastDescriptor);
    }

    @Override
    public void processElement(
            ServiceMetric metric, Context context, Collector<ServiceAnomaly> out) throws Exception {
        ServiceAnomalyState state = series.value();
        if (state == null) {
            state = new ServiceAnomalyState();
        }
        Optional<ServiceAnomaly> anomaly = state.observe(detectorConfig, metric);
        series.update(state);
        if (anomaly.isEmpty()) {
            return;
        }
        Long last = lastEmittedAt.value();
        if (last != null && cooldownMs > 0
                && metric.observedAtUnixMs() - last < cooldownMs) {
            return;
        }
        out.collect(anomaly.orElseThrow());
        lastEmittedAt.update(metric.observedAtUnixMs());
    }
}
