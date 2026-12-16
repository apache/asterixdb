/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.asterix.external.writer;

import org.apache.hyracks.algebricks.runtime.writers.ExternalWriterStats;
import org.apache.hyracks.api.job.profiling.IOperatorStats;
import org.apache.hyracks.api.job.profiling.OperatorStats;
import org.apache.hyracks.control.common.job.profiling.StatsCollector;
import org.junit.Assert;
import org.junit.Test;

public class ExternalWriterStatsTest {

    @Test
    public void writtenBytesAreSummedOverSinksAndKeptOutOfSpill() {
        StatsCollector collector = new StatsCollector();
        IOperatorStats first = new OperatorStats("external-writer-1", ExternalWriterStats.OPERATOR_ID);
        IOperatorStats second = new OperatorStats("external-writer-2", ExternalWriterStats.OPERATOR_ID);
        IOperatorStats other = new OperatorStats("other", "other");
        collector.add(first);
        collector.add(second);
        collector.add(other);
        ExternalWriterStats.addWrittenBytes(first, 1000);
        ExternalWriterStats.addWrittenBytes(second, 24);
        first.getTupleCounter().update(3);
        other.getTupleBytes().update(7);
        Assert.assertEquals(1024, ExternalWriterStats.getWrittenBytes(collector));
        Assert.assertEquals(3, ExternalWriterStats.getWrittenRecords(collector));
        // a task's aggregated bytes written are its spill writes
        Assert.assertEquals(0, collector.getAggregatedStats().getBytesWritten().get());
    }
}
