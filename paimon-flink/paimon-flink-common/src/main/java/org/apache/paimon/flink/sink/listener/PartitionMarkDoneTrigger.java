/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.flink.sink.listener;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.flink.sink.state.StateStore;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionTimeExtractor;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.StringUtils;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeutils.base.ListSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;
import java.time.zone.ZoneOffsetTransition;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.paimon.CoreOptions.PARTITION_MARK_DONE_WHEN_END_INPUT;
import static org.apache.paimon.flink.FlinkConnectorOptions.PARTITION_IDLE_TIME_TO_DONE;
import static org.apache.paimon.flink.FlinkConnectorOptions.PARTITION_TIME_INTERVAL;
import static org.apache.paimon.utils.PartitionPathUtils.extractPartitionSpecFromPath;

/** Trigger to mark partitions done with streaming job. */
public class PartitionMarkDoneTrigger {

    private static final Logger LOG = LoggerFactory.getLogger(PartitionMarkDoneTrigger.class);
    private static final ListStateDescriptor<List<String>> PENDING_PARTITIONS_STATE_DESC =
            new ListStateDescriptor<>(
                    "mark-done-pending-partitions",
                    new ListSerializer<>(StringSerializer.INSTANCE));

    private final State state;
    private final PartitionTimeExtractor timeExtractor;
    private final Set<String> datePartitionKeys;
    private final String defaultPartitionName;
    private final boolean legacyPartitionName;
    private final CoreOptions coreOptions;
    // can be null when markDoneWhenEndInput is true
    @Nullable private final Duration timeInterval;
    // can be null when markDoneWhenEndInput is true
    @Nullable private final Long idleTime;
    private final boolean markDoneWhenEndInput;
    private final Map<String, Long> pendingPartitions;

    public PartitionMarkDoneTrigger(
            State state,
            PartitionTimeExtractor timeExtractor,
            @Nullable Duration timeInterval,
            @Nullable Duration idleTime,
            boolean markDoneWhenEndInput)
            throws Exception {
        this(
                state,
                timeExtractor,
                null,
                timeInterval,
                idleTime,
                System.currentTimeMillis(),
                markDoneWhenEndInput);
    }

    public PartitionMarkDoneTrigger(
            State state,
            PartitionTimeExtractor timeExtractor,
            @Nullable RowType partitionType,
            @Nullable Duration timeInterval,
            @Nullable Duration idleTime,
            boolean markDoneWhenEndInput)
            throws Exception {
        this(
                state,
                timeExtractor,
                partitionType,
                CoreOptions.PARTITION_DEFAULT_NAME.defaultValue(),
                true,
                timeInterval,
                idleTime,
                System.currentTimeMillis(),
                markDoneWhenEndInput);
    }

    public PartitionMarkDoneTrigger(
            State state,
            PartitionTimeExtractor timeExtractor,
            @Nullable RowType partitionType,
            String defaultPartitionName,
            @Nullable Duration timeInterval,
            @Nullable Duration idleTime,
            boolean markDoneWhenEndInput)
            throws Exception {
        this(
                state,
                timeExtractor,
                partitionType,
                defaultPartitionName,
                true,
                timeInterval,
                idleTime,
                System.currentTimeMillis(),
                markDoneWhenEndInput);
    }

    public PartitionMarkDoneTrigger(
            State state,
            PartitionTimeExtractor timeExtractor,
            @Nullable RowType partitionType,
            String defaultPartitionName,
            boolean legacyPartitionName,
            @Nullable Duration timeInterval,
            @Nullable Duration idleTime,
            boolean markDoneWhenEndInput)
            throws Exception {
        this(
                state,
                timeExtractor,
                partitionType,
                defaultPartitionName,
                legacyPartitionName,
                timeInterval,
                idleTime,
                System.currentTimeMillis(),
                markDoneWhenEndInput);
    }

    public PartitionMarkDoneTrigger(
            State state,
            PartitionTimeExtractor timeExtractor,
            @Nullable Duration timeInterval,
            @Nullable Duration idleTime,
            long currentTimeMillis,
            boolean markDoneWhenEndInput)
            throws Exception {
        this(
                state,
                timeExtractor,
                null,
                CoreOptions.PARTITION_DEFAULT_NAME.defaultValue(),
                true,
                timeInterval,
                idleTime,
                currentTimeMillis,
                markDoneWhenEndInput);
    }

    public PartitionMarkDoneTrigger(
            State state,
            PartitionTimeExtractor timeExtractor,
            @Nullable RowType partitionType,
            @Nullable Duration timeInterval,
            @Nullable Duration idleTime,
            long currentTimeMillis,
            boolean markDoneWhenEndInput)
            throws Exception {
        this(
                state,
                timeExtractor,
                partitionType,
                CoreOptions.PARTITION_DEFAULT_NAME.defaultValue(),
                true,
                timeInterval,
                idleTime,
                currentTimeMillis,
                markDoneWhenEndInput);
    }

    public PartitionMarkDoneTrigger(
            State state,
            PartitionTimeExtractor timeExtractor,
            @Nullable RowType partitionType,
            String defaultPartitionName,
            @Nullable Duration timeInterval,
            @Nullable Duration idleTime,
            long currentTimeMillis,
            boolean markDoneWhenEndInput)
            throws Exception {
        this(
                state,
                timeExtractor,
                partitionType,
                defaultPartitionName,
                true,
                timeInterval,
                idleTime,
                currentTimeMillis,
                markDoneWhenEndInput);
    }

    public PartitionMarkDoneTrigger(
            State state,
            PartitionTimeExtractor timeExtractor,
            @Nullable RowType partitionType,
            String defaultPartitionName,
            boolean legacyPartitionName,
            @Nullable Duration timeInterval,
            @Nullable Duration idleTime,
            long currentTimeMillis,
            boolean markDoneWhenEndInput)
            throws Exception {
        this(
                state,
                timeExtractor,
                partitionType,
                defaultPartitionName,
                legacyPartitionName,
                timeInterval,
                idleTime,
                currentTimeMillis,
                markDoneWhenEndInput,
                new CoreOptions(Collections.emptyMap()));
    }

    private PartitionMarkDoneTrigger(
            State state,
            PartitionTimeExtractor timeExtractor,
            @Nullable RowType partitionType,
            String defaultPartitionName,
            boolean legacyPartitionName,
            @Nullable Duration timeInterval,
            @Nullable Duration idleTime,
            long currentTimeMillis,
            boolean markDoneWhenEndInput,
            CoreOptions coreOptions)
            throws Exception {
        this.pendingPartitions = new HashMap<>();
        this.state = state;
        this.timeExtractor = timeExtractor;
        this.datePartitionKeys = extractDatePartitionKeys(partitionType);
        this.defaultPartitionName = defaultPartitionName;
        this.legacyPartitionName = legacyPartitionName;
        this.coreOptions = coreOptions;
        this.timeInterval = timeInterval;
        this.idleTime = idleTime == null ? null : idleTime.toMillis();
        this.markDoneWhenEndInput = markDoneWhenEndInput;
        state.restore().forEach(p -> pendingPartitions.put(p, currentTimeMillis));
    }

    public void notifyPartition(String partition) {
        notifyPartition(partition, System.currentTimeMillis());
    }

    @VisibleForTesting
    void notifyPartition(String partition, long currentTimeMillis) {
        if (!StringUtils.isNullOrWhitespaceOnly(partition)) {
            this.pendingPartitions.put(partition, currentTimeMillis);
        }
    }

    boolean shouldMarkDoneOnEndInput(boolean endInput) {
        return endInput && markDoneWhenEndInput;
    }

    public List<String> donePartitions(boolean endInput) {
        return donePartitions(endInput, System.currentTimeMillis(), false);
    }

    List<String> donePartitions(boolean endInput, long currentTimeMillis) {
        return donePartitions(endInput, currentTimeMillis, false);
    }

    @VisibleForTesting
    List<String> donePartitions(
            boolean endInput, long currentTimeMillis, boolean watermarkEnabled) {
        if (endInput && markDoneWhenEndInput) {
            return new ArrayList<>(pendingPartitions.keySet());
        }

        if (watermarkEnabled && currentTimeMillis == Long.MIN_VALUE) {
            return Collections.emptyList();
        }

        if (timeInterval == null || idleTime == null) {
            return Collections.emptyList();
        }
        LOG.debug(
                "End input is true and markDoneWhenEndInput is enabled, mark all pending partitions done: {}",
                String.join(",", pendingPartitions.keySet()));

        ZoneId zone =
                watermarkEnabled
                        ? ZoneId.of(coreOptions.sinkWatermarkTimeZone())
                        : coreOptions.sinkProcessTimeZone();

        List<String> needDone = new ArrayList<>();
        Iterator<Map.Entry<String, Long>> iter = pendingPartitions.entrySet().iterator();
        while (iter.hasNext()) {
            Map.Entry<String, Long> entry = iter.next();
            String partition = entry.getKey();
            long lastUpdateTime = entry.getValue();
            LOG.debug(
                    "Partition {} is in progress, last update time: {}",
                    partition,
                    entry.getValue());

            Optional<LocalDateTime> partitionLocalDateTimeOpt = extractDateTime(partition);
            // skip illegal partition
            if (!partitionLocalDateTimeOpt.isPresent()) {
                LOG.debug("Partition {} is illegal, skip it", partition);
                iter.remove();
                continue;
            }

            LocalDateTime partitionStart = partitionLocalDateTimeOpt.get();
            long partitionEndTime = toPartitionEndMillis(partitionStart.plus(timeInterval), zone);
            lastUpdateTime = Math.max(lastUpdateTime, partitionEndTime);
            LOG.debug(
                    "Partition {} start time: {}, end time: {}, last update time after compare: {}",
                    partition,
                    partitionStart,
                    partitionEndTime,
                    lastUpdateTime);

            if (currentTimeMillis - lastUpdateTime > idleTime) {
                LOG.debug(
                        "Partition {} is idle for {} greater than idleTime {}, mark it done",
                        partition,
                        currentTimeMillis - lastUpdateTime,
                        idleTime);
                needDone.add(partition);
                iter.remove();
            } else {
                LOG.debug(
                        "Partition {} is idle for {} less than idleTime {}, no not mark it done",
                        partition,
                        currentTimeMillis - lastUpdateTime,
                        idleTime);
            }
        }
        LOG.debug("Need done partitions: {}", String.join(",", needDone));
        return needDone;
    }

    private static long toPartitionEndMillis(LocalDateTime end, ZoneId zone) {
        ZoneOffsetTransition transition = zone.getRules().getTransition(end);
        // The end is exclusive. At the start of an overlap the partition ends at the first
        // occurrence, but inside the overlap it must cover the second occurrence as well.
        if (transition != null
                && transition.isOverlap()
                && end.isAfter(transition.getDateTimeAfter())) {
            return end.toInstant(transition.getOffsetAfter()).toEpochMilli();
        }
        return end.atZone(zone).toInstant().toEpochMilli();
    }

    @VisibleForTesting
    Optional<LocalDateTime> extractDateTime(String partition) {
        LinkedHashMap<String, String> spec = extractPartitionSpecFromPath(new Path(partition));
        boolean hasNullDateKey = !datePartitionKeys.isEmpty() && normalizeDatePartitionValues(spec);
        if (timeExtractor == null) {
            throw new NullPointerException("timeExtractor must not be null");
        }
        try {
            return Optional.of(timeExtractor.extract(spec));
        } catch (DateTimeParseException e) {
            LOG.warn(
                    "Can't extract datetime from partition {}, please check configuration items 'partition.timestamp-formatter' and 'partition.timestamp-pattern'.",
                    partition);
            return Optional.empty();
        } catch (NullPointerException e) {
            if (hasNullDateKey) {
                LOG.debug(
                        "Can't extract datetime from partition {} because a DATE partition key used for time extraction has default/null value.",
                        partition);
                return Optional.empty();
            }
            throw e;
        }
    }

    private static Set<String> extractDatePartitionKeys(@Nullable RowType partitionType) {
        if (partitionType == null) {
            return Collections.emptySet();
        }
        Set<String> dateKeys = new HashSet<>();
        for (DataField field : partitionType.getFields()) {
            if (field.type().getTypeRoot() == DataTypeRoot.DATE) {
                dateKeys.add(field.name());
            }
        }
        return dateKeys.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(dateKeys);
    }

    private boolean normalizeDatePartitionValues(LinkedHashMap<String, String> spec) {
        boolean hasNullDateKey = false;
        for (String dateKey : datePartitionKeys) {
            if (!spec.containsKey(dateKey)) {
                continue;
            }
            String value = spec.get(dateKey);
            if (value == null || value.equals(defaultPartitionName)) {
                spec.put(dateKey, null);
                hasNullDateKey = true;
                continue;
            }
            if (!legacyPartitionName) {
                continue;
            }
            try {
                spec.put(dateKey, LocalDate.ofEpochDay(Integer.parseInt(value)).toString());
            } catch (NumberFormatException ignored) {
                // Leave non-numeric values (e.g. yyyy-MM-dd from non-legacy partition paths)
                // untouched.
            }
        }
        return hasNullDateKey;
    }

    public void snapshotState() throws Exception {
        state.update(new ArrayList<>(pendingPartitions.keySet()));
    }

    /** State to store partitions. */
    public interface State {
        List<String> restore() throws Exception;

        void update(List<String> partitions) throws Exception;
    }

    /** State to store partitions with streaming job. */
    private static class PartitionMarkDoneTriggerState implements State {

        private final boolean isRestored;
        private final ListState<List<String>> pendingPartitionsState;

        public PartitionMarkDoneTriggerState(boolean isRestored, StateStore stateStore)
                throws Exception {
            this.isRestored = isRestored;
            this.pendingPartitionsState = stateStore.getListState(PENDING_PARTITIONS_STATE_DESC);
        }

        @Override
        public List<String> restore() throws Exception {
            List<String> pendingPartitions = new ArrayList<>();
            if (isRestored) {
                Iterator<List<String>> state = pendingPartitionsState.get().iterator();
                if (state.hasNext()) {
                    pendingPartitions.addAll(state.next());
                }
            }
            return pendingPartitions;
        }

        @Override
        public void update(List<String> partitions) throws Exception {
            pendingPartitionsState.update(Collections.singletonList(partitions));
        }
    }

    public static PartitionMarkDoneTrigger create(
            CoreOptions coreOptions, boolean isRestored, StateStore stateStore) throws Exception {
        return create(coreOptions, null, isRestored, stateStore);
    }

    public static PartitionMarkDoneTrigger create(
            CoreOptions coreOptions,
            @Nullable RowType partitionType,
            boolean isRestored,
            StateStore stateStore)
            throws Exception {
        Options options = coreOptions.toConfiguration();
        return new PartitionMarkDoneTrigger(
                new PartitionMarkDoneTrigger.PartitionMarkDoneTriggerState(isRestored, stateStore),
                new PartitionTimeExtractor(
                        coreOptions.partitionTimestampPattern(),
                        coreOptions.partitionTimestampFormatter()),
                partitionType,
                coreOptions.partitionDefaultName(),
                coreOptions.legacyPartitionName(),
                options.get(PARTITION_TIME_INTERVAL),
                options.get(PARTITION_IDLE_TIME_TO_DONE),
                System.currentTimeMillis(),
                options.get(PARTITION_MARK_DONE_WHEN_END_INPUT),
                coreOptions);
    }
}
