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

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.UUID;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.statistics.IOStatisticsContext;
import org.apache.hadoop.fs.statistics.StreamStatisticNames;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.profiling.IOperatorStats;
import org.apache.hyracks.api.job.profiling.IStatsCollector;
import org.apache.hyracks.api.job.profiling.OperatorStats;

/**
 * Counts the bytes an external scan reads from its store, as they arrive from it: before decompression, and before
 * any parsing. Readers that fetch objects through a store's own client count on the stream {@link #count} wraps;
 * readers that go through a Hadoop file system are counted by Hadoop's own statistics. Both are kept per thread, the
 * scan's task thread, so a scan takes {@link #onThisThread()} before and after it reads and keeps the difference.
 * <p>
 * S3A is the exception to Hadoop's per-thread statistics: a vectored read, which Parquet uses by default, fetches its
 * ranges on S3A's own thread pool, and those bytes are credited to the pool's threads rather than the scan's. So S3A
 * is counted instead from the thread's {@link IOStatisticsContext}, into which each S3A stream adds every byte it
 * read, vectored or not, when it is closed; the context is the one of the thread that opened the stream.
 * <p>
 * A scan's bytes are kept on stats of their own, on the tuple bytes counter, the way
 * {@code ExternalWriterStats} keeps a sink's: a task's aggregated bytes read are its spill reads, and its aggregated
 * stats leave tuple bytes out.
 */
public final class ExternalReadBytes {

    /** The operator id of every scan's read-bytes stats, by which {@link #getReadBytes} finds them */
    public static final String OPERATOR_ID = "external-reader";

    private static final String S3A = "s3a";
    private static final ThreadLocal<long[]> READ = ThreadLocal.withInitial(() -> new long[1]);

    private ExternalReadBytes() {
    }

    /** @return the given stream from a store, counting what is read from it on the reading thread */
    public static InputStream count(InputStream fromStore) {
        return new FilterInputStream(fromStore) {
            @Override
            public int read() throws IOException {
                int b = in.read();
                if (b >= 0) {
                    READ.get()[0]++;
                }
                return b;
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                int n = in.read(b, off, len);
                if (n > 0) {
                    READ.get()[0] += n;
                }
                return n;
            }

            @Override
            public long skip(long n) throws IOException {
                // skipped bytes were fetched from the store all the same
                long skipped = in.skip(n);
                if (skipped > 0) {
                    READ.get()[0] += skipped;
                }
                return skipped;
            }
        };
    }

    /** @return the bytes this thread has read from external stores so far, through counted streams and Hadoop */
    @SuppressWarnings("deprecation") // the per-scheme statistics are the only ones kept per thread
    public static long onThisThread() {
        long read = READ.get()[0];
        boolean s3aInContext = IOStatisticsContext.enabled();
        for (FileSystem.Statistics statistics : FileSystem.getAllStatistics()) {
            if (!(s3aInContext && S3A.equals(statistics.getScheme()))) {
                read += statistics.getThreadStatistics().getBytesRead();
            }
        }
        if (s3aInContext) {
            Long s3a = IOStatisticsContext.getCurrentIOStatisticsContext().getIOStatistics().counters()
                    .get(StreamStatisticNames.STREAM_READ_BYTES);
            read += s3a != null ? s3a : 0;
        }
        return read;
    }

    /** @return new stats, in the given task, for the bytes one scan read; see {@link #addReadBytes} */
    public static IOperatorStats register(IHyracksTaskContext ctx) throws HyracksDataException {
        // each scan of a task needs a name of its own, as the collector refuses a second stats of the same name
        IOperatorStats stats = new OperatorStats(OPERATOR_ID + "-" + UUID.randomUUID(), OPERATOR_ID);
        ctx.getStatsCollector().add(stats);
        return stats;
    }

    /** Counts bytes a scan read, on stats from {@link #register} */
    public static void addReadBytes(IOperatorStats stats, long bytes) {
        stats.getTupleBytes().update(bytes);
    }

    /** @return the bytes read by the scans whose stats the given task collected */
    public static long getReadBytes(IStatsCollector statsCollector) {
        long read = 0;
        for (IOperatorStats stats : statsCollector.getAllOperatorStats().values()) {
            if (OPERATOR_ID.equals(stats.getOperatorId())) {
                read += stats.getTupleBytes().get();
            }
        }
        return read;
    }
}
