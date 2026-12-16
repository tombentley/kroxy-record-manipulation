/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.List;
import java.util.function.Consumer;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.record.internal.BaseRecords;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;

/**
 * One partition's records plus the manipulations applicable to it.
 *
 * @param topicName the topic name (already resolved and matched)
 * @param partitionIndex the partition's index within its topic, as carried by the message
 * @param subject the subject of the client on whose behalf the records are being processed
 * @param records the partition's records
 * @param manipulations the manipulations applicable to this topic/direction/subject, in configured order
 * @param writeBack invoked with the transformed records
 * @param failPartition invoked with an error code when the partition fails and the configured error policy for
 *                      that failure is {@code respond}; rewrites the partition in place with no records and the
 *                      given error code. Ignored on the produce path (there the whole request is short-circuited)
 */
record PartitionWorkItem(String topicName,
                         int partitionIndex,
                         Subject subject,
                         BaseRecords records,
                         List<CompiledManipulation> manipulations,
                         Consumer<MemoryRecords> writeBack,
                         Consumer<Short> failPartition) {

    PartitionWorkItem {
        manipulations = List.copyOf(manipulations);
    }
}
