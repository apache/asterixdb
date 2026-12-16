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
package org.apache.asterix.external.util;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hadoop.fs.statistics.IOStatisticsAggregator;
import org.apache.hadoop.fs.statistics.IOStatisticsContext;
import org.apache.hadoop.fs.statistics.StreamStatisticNames;
import org.apache.hadoop.fs.statistics.impl.IOStatisticsBinding;
import org.apache.hadoop.fs.statistics.impl.IOStatisticsStore;
import org.apache.hyracks.api.job.profiling.IOperatorStats;
import org.apache.hyracks.api.job.profiling.OperatorStats;
import org.apache.hyracks.control.common.job.profiling.StatsCollector;
import org.junit.Assert;
import org.junit.Test;

public class ExternalReadBytesTest {

    @Test
    public void countsWhatIsReadOnTheReadingThread() throws Exception {
        long before = ExternalReadBytes.onThisThread();
        try (InputStream in = ExternalReadBytes.count(new ByteArrayInputStream(new byte[100]))) {
            Assert.assertEquals(0, in.read());
            Assert.assertEquals(10, in.read(new byte[10]));
            Assert.assertEquals(20, in.skip(20));
            Assert.assertEquals(69, in.read(new byte[1000], 0, 1000));
            // the end of the stream reads nothing
            Assert.assertEquals(-1, in.read());
            Assert.assertEquals(-1, in.read(new byte[10]));
        }
        Assert.assertEquals(100, ExternalReadBytes.onThisThread() - before);
    }

    /**
     * An S3A stream adds what it read, vectored reads on its pool's threads included, to the context of the thread
     * that opened it, and does so when it is closed, on whichever thread closes it.
     */
    @Test
    public void s3aStreamsCountForTheThreadThatOpenedThem() throws Exception {
        Assert.assertTrue(IOStatisticsContext.enabled());
        long before = ExternalReadBytes.onThisThread();
        // as S3A takes it when it opens a stream, on the scan thread
        IOStatisticsAggregator openedBy = IOStatisticsContext.getCurrentIOStatisticsContext().getAggregator();
        AtomicLong closerThread = new AtomicLong();
        Thread closer = new Thread(() -> {
            long start = ExternalReadBytes.onThisThread();
            IOStatisticsStore stream = IOStatisticsBinding.iostatisticsStore()
                    .withCounters(StreamStatisticNames.STREAM_READ_BYTES).build();
            stream.incrementCounter(StreamStatisticNames.STREAM_READ_BYTES, 4096);
            openedBy.aggregate(stream);
            closerThread.set(ExternalReadBytes.onThisThread() - start);
        });
        closer.start();
        closer.join();
        Assert.assertEquals(0, closerThread.get());
        Assert.assertEquals(4096, ExternalReadBytes.onThisThread() - before);
    }

    @Test
    public void anotherThreadsReadsAreNotThisThreads() throws Exception {
        long before = ExternalReadBytes.onThisThread();
        AtomicLong otherThread = new AtomicLong();
        Thread reader = new Thread(() -> {
            try (InputStream in = ExternalReadBytes.count(new ByteArrayInputStream(new byte[50]))) {
                long start = ExternalReadBytes.onThisThread();
                in.readAllBytes();
                otherThread.set(ExternalReadBytes.onThisThread() - start);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        reader.start();
        reader.join();
        Assert.assertEquals(50, otherThread.get());
        Assert.assertEquals(before, ExternalReadBytes.onThisThread());
    }

    @Test
    public void readBytesAreSummedOverScansAndKeptOutOfSpill() throws Exception {
        StatsCollector collector = new StatsCollector();
        IOperatorStats first = new OperatorStats("external-reader-1", ExternalReadBytes.OPERATOR_ID);
        IOperatorStats second = new OperatorStats("external-reader-2", ExternalReadBytes.OPERATOR_ID);
        IOperatorStats other = new OperatorStats("other", "other");
        collector.add(first);
        collector.add(second);
        collector.add(other);
        ExternalReadBytes.addReadBytes(first, 300);
        ExternalReadBytes.addReadBytes(second, 200);
        other.getTupleBytes().update(7);
        Assert.assertEquals(500, ExternalReadBytes.getReadBytes(collector));
        // a task's aggregated bytes read are its spill reads
        Assert.assertEquals(0, collector.getAggregatedStats().getBytesRead().get());
    }
}
