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
package org.apache.asterix.app.result;

public class ResponseMetrics {

    private long elapsedTime;
    private long executionTime;
    private long resultCount;
    private long resultSize;
    private long processedObjects;
    private long errorCount;
    private long warnCount;
    private long diskIoCount;
    private long compileTime;
    private long queueWaitTime;
    private double bufferCacheHitRatio;
    private long bufferCachePageReadCount;
    private long cloudReadRequestsCount;
    private long cloudPagesReadCount;
    private long cloudPagesPersistedCount;
    private long mutationCount = -1;
    private long lockWaitTime = -1;
    private long requestQueueTime = -1;
    private long listedFiles;
    private long filteredFiles;
    private long spillBytesWritten;
    private long spillBytesRead;

    private ResponseMetrics() {
    }

    public static ResponseMetrics of(long elapsedTimeNanos, long executionTimeNanos, long resultCount, long resultSize,
            long processedObjects, long errorCount, long warnCount, long compileTimeNanos, long queueWaitTimeNanos,
            double bufferCacheHitRatio, long bufferCachePageReadCount, long cloudRequestsCount,
            long cloudPagesReadCount, long cloudPagesPersistedCount) {
        ResponseMetrics metrics = new ResponseMetrics();
        metrics.elapsedTime = elapsedTimeNanos;
        metrics.executionTime = executionTimeNanos;
        metrics.resultCount = resultCount;
        metrics.resultSize = resultSize;
        metrics.processedObjects = processedObjects;
        metrics.errorCount = errorCount;
        metrics.warnCount = warnCount;
        metrics.compileTime = compileTimeNanos;
        metrics.queueWaitTime = queueWaitTimeNanos;
        metrics.bufferCacheHitRatio = bufferCacheHitRatio;
        metrics.bufferCachePageReadCount = bufferCachePageReadCount;
        metrics.cloudReadRequestsCount = cloudRequestsCount;
        metrics.cloudPagesReadCount = cloudPagesReadCount;
        metrics.cloudPagesPersistedCount = cloudPagesPersistedCount;
        return metrics;
    }

    public long getElapsedTimeNanos() {
        return elapsedTime;
    }

    public long getExecutionTimeNanos() {
        return executionTime;
    }

    public long getResultCount() {
        return resultCount;
    }

    public long getResultSize() {
        return resultSize;
    }

    public long getProcessedObjects() {
        return processedObjects;
    }

    /** @return the records written by DML, negative if none ran */
    public long getMutationCount() {
        return mutationCount;
    }

    public ResponseMetrics setMutationCount(long mutationCount) {
        this.mutationCount = mutationCount;
        return this;
    }

    /** @return the time spent waiting for metadata and compilation locks, negative where that is not reported */
    public long getLockWaitTimeNanos() {
        return lockWaitTime;
    }

    public ResponseMetrics setLockWaitTimeNanos(long lockWaitTimeNanos) {
        this.lockWaitTime = lockWaitTimeNanos;
        return this;
    }

    /** @return the time the request waited for a thread to handle it, negative where that is not reported */
    public long getRequestQueueTimeNanos() {
        return requestQueueTime;
    }

    public ResponseMetrics setRequestQueueTimeNanos(long requestQueueTimeNanos) {
        this.requestQueueTime = requestQueueTimeNanos;
        return this;
    }

    /** @return the files listing external stores returned, before any was filtered out */
    public long getListedFiles() {
        return listedFiles;
    }

    /** @return the files listing external stores filtered out */
    public long getFilteredFiles() {
        return filteredFiles;
    }

    public ResponseMetrics setListing(long listedFiles, long filteredFiles) {
        this.listedFiles = listedFiles;
        this.filteredFiles = filteredFiles;
        return this;
    }

    public long getSpillBytesWritten() {
        return spillBytesWritten;
    }

    public long getSpillBytesRead() {
        return spillBytesRead;
    }

    public ResponseMetrics setSpill(long spillBytesWritten, long spillBytesRead) {
        this.spillBytesWritten = spillBytesWritten;
        this.spillBytesRead = spillBytesRead;
        return this;
    }

    public long getErrorCount() {
        return errorCount;
    }

    public long getWarnCount() {
        return warnCount;
    }

    public long getCompileTimeNanos() {
        return compileTime;
    }

    public long getQueueWaitTimeNanos() {
        return queueWaitTime;
    }

    public double getBufferCacheHitRatio() {
        return bufferCacheHitRatio;
    }

    public long getBufferCachePageReadCount() {
        return bufferCachePageReadCount;
    }

    public long getCloudReadRequestsCount() {
        return cloudReadRequestsCount;
    }

    public long getCloudPagesReadCount() {
        return cloudPagesReadCount;
    }

    public long getCloudPagesPersistedCount() {
        return cloudPagesPersistedCount;
    }
}
