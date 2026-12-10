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
package org.apache.asterix.app.result.fields;

import java.io.PrintWriter;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.asterix.api.http.server.ResultUtil;
import org.apache.asterix.app.result.ResponseMetrics;
import org.apache.asterix.common.api.Duration;
import org.apache.asterix.common.api.IResponseFieldPrinter;
import org.apache.hyracks.util.JSONUtil;

public class MetricsPrinter implements IResponseFieldPrinter {

    public enum Metrics {
        ELAPSED_TIME("elapsedTime"),
        EXECUTION_TIME("executionTime"),
        COMPILE_TIME("compileTime"),
        QUEUE_WAIT_TIME("queueWaitTime"),
        LOCK_WAIT_TIME("lockWaitTime"),
        REQUEST_QUEUE_TIME("requestQueueTime"),
        RESULT_COUNT("resultCount"),
        RESULT_SIZE("resultSize"),
        ERROR_COUNT("errorCount"),
        PROCESSED_OBJECTS_COUNT("processedObjects"),
        MUTATION_COUNT("mutationCount"),
        LISTED_FILES_COUNT("listedFiles"),
        FILTERED_FILES_COUNT("filteredFiles"),
        SPILL_BYTES_WRITTEN("spillBytesWritten"),
        SPILL_BYTES_READ("spillBytesRead"),
        WARNING_COUNT("warningCount"),
        BUFFERCACHE_HIT_RATIO("bufferCacheHitRatio"),
        BUFFERCACHE_PAGEREAD_COUNT("bufferCachePageReadCount"),
        REMOTE_STORAGE_REQUESTS_COUNT("remoteStorageRequestsCount"),
        REMOTE_STORAGE_PAGES_READ_COUNT("remoteStoragePagesReadCount"),
        REMOTE_PAGES_PERSISTED_COUNT("remoteStoragePagesPersistedCount");

        private final String str;

        Metrics(String str) {
            this.str = str;
        }

        public String str() {
            return str;
        }
    }

    private static final Set<Metrics> ALL_METRICS = Set.of(Metrics.values());
    public static final String FIELD_NAME = "metrics";
    private final ResponseMetrics metrics;
    private final Charset resultCharset;
    private final Set<Metrics> selectedMetrics;
    private final Map<String, String> extraMetrics;

    public MetricsPrinter(ResponseMetrics metrics, Charset resultCharset) {
        this(metrics, resultCharset, null);
    }

    public MetricsPrinter(ResponseMetrics metrics, Charset resultCharset, Set<Metrics> selectedMetrics) {
        this(metrics, resultCharset, selectedMetrics, Map.of());
    }

    /**
     * @param extraMetrics
     *            printed after the standard metrics, by name; each value already in JSON
     */
    public MetricsPrinter(ResponseMetrics metrics, Charset resultCharset, Set<Metrics> selectedMetrics,
            Map<String, String> extraMetrics) {
        this.metrics = metrics;
        this.resultCharset = resultCharset;
        this.selectedMetrics = selectedMetrics == null ? ALL_METRICS : selectedMetrics;
        this.extraMetrics = extraMetrics;
    }

    @Override
    public void print(PrintWriter pw) {
        boolean useAscii = !StandardCharsets.UTF_8.equals(resultCharset)
                && !"μ".contentEquals(resultCharset.decode(resultCharset.encode("μ")));

        final boolean hasErrors = metrics.getErrorCount() > 0;
        final boolean hasWarnings = metrics.getWarnCount() > 0;
        final boolean usedCache = !(Double.isNaN(metrics.getBufferCacheHitRatio()));
        final boolean madeCloudReadRequests = metrics.getCloudReadRequestsCount() > 0;

        // Entry representation with typed value
        abstract class Entry {
            final Metrics m;

            Entry(Metrics m) {
                this.m = m;
            }

            abstract void print(PrintWriter out, boolean more);
        }
        class StringEntry extends Entry {
            final String v;

            StringEntry(Metrics m, String v) {
                super(m);
                this.v = v;
            }

            @Override
            void print(PrintWriter out, boolean more) {
                ResultUtil.printField(out, m.str(), v, more);
            }
        }
        class LongEntry extends Entry {
            final long v;

            LongEntry(Metrics m, long v) {
                super(m);
                this.v = v;
            }

            @Override
            void print(PrintWriter out, boolean more) {
                ResultUtil.printField(out, m.str(), v, more);
            }
        }

        List<Entry> entries = new ArrayList<>();

        if (isSelected(Metrics.ELAPSED_TIME))
            entries.add(new StringEntry(Metrics.ELAPSED_TIME,
                    Duration.formatNanos(metrics.getElapsedTimeNanos(), useAscii)));
        if (isSelected(Metrics.EXECUTION_TIME))
            entries.add(new StringEntry(Metrics.EXECUTION_TIME,
                    Duration.formatNanos(metrics.getExecutionTimeNanos(), useAscii)));
        if (isSelected(Metrics.COMPILE_TIME))
            entries.add(new StringEntry(Metrics.COMPILE_TIME,
                    Duration.formatNanos(metrics.getCompileTimeNanos(), useAscii)));
        if (isSelected(Metrics.QUEUE_WAIT_TIME))
            entries.add(new StringEntry(Metrics.QUEUE_WAIT_TIME,
                    Duration.formatNanos(metrics.getQueueWaitTimeNanos(), useAscii)));
        if (metrics.getLockWaitTimeNanos() >= 0 && isSelected(Metrics.LOCK_WAIT_TIME))
            entries.add(new StringEntry(Metrics.LOCK_WAIT_TIME,
                    Duration.formatNanos(metrics.getLockWaitTimeNanos(), useAscii)));
        if (metrics.getRequestQueueTimeNanos() >= 0 && isSelected(Metrics.REQUEST_QUEUE_TIME))
            entries.add(new StringEntry(Metrics.REQUEST_QUEUE_TIME,
                    Duration.formatNanos(metrics.getRequestQueueTimeNanos(), useAscii)));
        if (isSelected(Metrics.RESULT_COUNT))
            entries.add(new LongEntry(Metrics.RESULT_COUNT, metrics.getResultCount()));
        if (isSelected(Metrics.RESULT_SIZE))
            entries.add(new LongEntry(Metrics.RESULT_SIZE, metrics.getResultSize()));
        if (isSelected(Metrics.PROCESSED_OBJECTS_COUNT))
            entries.add(new LongEntry(Metrics.PROCESSED_OBJECTS_COUNT, metrics.getProcessedObjects()));
        if (metrics.getMutationCount() >= 0 && isSelected(Metrics.MUTATION_COUNT))
            entries.add(new LongEntry(Metrics.MUTATION_COUNT, metrics.getMutationCount()));
        // like the remote storage counts, printed only where there is something to report
        if (metrics.getListedFiles() > 0) {
            if (isSelected(Metrics.LISTED_FILES_COUNT)) {
                entries.add(new LongEntry(Metrics.LISTED_FILES_COUNT, metrics.getListedFiles()));
            }
            if (isSelected(Metrics.FILTERED_FILES_COUNT)) {
                entries.add(new LongEntry(Metrics.FILTERED_FILES_COUNT, metrics.getFilteredFiles()));
            }
        }
        // likewise, as most statements spill nothing
        if (metrics.getSpillBytesWritten() > 0 || metrics.getSpillBytesRead() > 0) {
            if (isSelected(Metrics.SPILL_BYTES_WRITTEN)) {
                entries.add(new LongEntry(Metrics.SPILL_BYTES_WRITTEN, metrics.getSpillBytesWritten()));
            }
            if (isSelected(Metrics.SPILL_BYTES_READ)) {
                entries.add(new LongEntry(Metrics.SPILL_BYTES_READ, metrics.getSpillBytesRead()));
            }
        }

        if (usedCache) {
            if (isSelected(Metrics.BUFFERCACHE_HIT_RATIO)) {
                String pctValue = String.format("%.2f%%", metrics.getBufferCacheHitRatio() * 100);
                entries.add(new StringEntry(Metrics.BUFFERCACHE_HIT_RATIO, pctValue));
            }
            if (isSelected(Metrics.BUFFERCACHE_PAGEREAD_COUNT)) {
                entries.add(new LongEntry(Metrics.BUFFERCACHE_PAGEREAD_COUNT, metrics.getBufferCachePageReadCount()));
            }
        }

        if (madeCloudReadRequests) {
            if (isSelected(Metrics.REMOTE_STORAGE_REQUESTS_COUNT)) {
                entries.add(new LongEntry(Metrics.REMOTE_STORAGE_REQUESTS_COUNT, metrics.getCloudReadRequestsCount()));
            }
            if (isSelected(Metrics.REMOTE_STORAGE_PAGES_READ_COUNT)) {
                entries.add(new LongEntry(Metrics.REMOTE_STORAGE_PAGES_READ_COUNT, metrics.getCloudPagesReadCount()));
            }
            if (isSelected(Metrics.REMOTE_PAGES_PERSISTED_COUNT)) {
                entries.add(new LongEntry(Metrics.REMOTE_PAGES_PERSISTED_COUNT, metrics.getCloudPagesPersistedCount()));
            }
        }

        if (hasWarnings && isSelected(Metrics.WARNING_COUNT)) {
            entries.add(new LongEntry(Metrics.WARNING_COUNT, metrics.getWarnCount()));
        }
        if (hasErrors && isSelected(Metrics.ERROR_COUNT)) {
            entries.add(new LongEntry(Metrics.ERROR_COUNT, metrics.getErrorCount()));
        }

        pw.print("\t\"");
        pw.print(FIELD_NAME);
        pw.print("\": {\n");
        for (int i = 0; i < entries.size(); i++) {
            Entry e = entries.get(i);
            boolean hasMore = i < entries.size() - 1 || !extraMetrics.isEmpty();
            pw.print("\t");
            e.print(pw, hasMore);
            pw.print("\n");
        }
        for (Iterator<Map.Entry<String, String>> it = extraMetrics.entrySet().iterator(); it.hasNext();) {
            Map.Entry<String, String> extra = it.next();
            pw.append("\t\t").append(JSONUtil.quoteAndEscape(extra.getKey())).append(": ").append(extra.getValue());
            pw.print(it.hasNext() ? ",\n" : "\n");
        }
        pw.print("\t}");
    }

    private boolean isSelected(Metrics m) {
        return selectedMetrics.contains(m);
    }

    @Override
    public String getName() {
        return FIELD_NAME;
    }
}
