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
package org.apache.asterix.translator;

import java.util.List;
import java.util.Set;

import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.api.result.IResultMetadata;

import com.fasterxml.jackson.databind.node.ObjectNode;

public class ResultMetadata implements IResultMetadata {
    private static final long serialVersionUID = 1905367559307369037L;

    private final SessionConfig.OutputFormat format;
    private long jobDuration;
    private long processedObjects;
    private long mutationCount;
    private long diskIoCount;
    private double bufferCacheHitRatio;
    private ObjectNode profile;
    private Set<Warning> warnings;
    private long totalWarningsCount;
    private transient List<Object> outputTypes;
    private long queueWaitTimeInNanos;
    private long bufferCachePageReadCount;
    private long cloudReadRequestsCount;
    private long cloudPagesReadCount;
    private long cloudPagesPersistedCount;
    private long resultCount;
    private long compileTime;
    private long createTime;
    private long endTime;
    private boolean resultSetOrdered;
    private boolean cachedPlan;
    private long listedFiles;
    private long filteredFiles;
    private long spillBytesWritten;
    private long spillBytesRead;

    public ResultMetadata(SessionConfig.OutputFormat format) {
        this.format = format;
    }

    public SessionConfig.OutputFormat getFormat() {
        return format;
    }

    public long getProcessedObjects() {
        return processedObjects;
    }

    public void setProcessedObjects(long processedObjects) {
        this.processedObjects = processedObjects;
    }

    /** @return the files listing external stores returned when the job was compiled, before any was filtered out */
    public long getListedFiles() {
        return listedFiles;
    }

    /** @return the files listing external stores filtered out when the job was compiled */
    public long getFilteredFiles() {
        return filteredFiles;
    }

    public void setListing(long listedFiles, long filteredFiles) {
        this.listedFiles = listedFiles;
        this.filteredFiles = filteredFiles;
    }

    public long getMutationCount() {
        return mutationCount;
    }

    public long getSpillBytesWritten() {
        return spillBytesWritten;
    }

    public long getSpillBytesRead() {
        return spillBytesRead;
    }

    public void setSpill(long spillBytesWritten, long spillBytesRead) {
        this.spillBytesWritten = spillBytesWritten;
        this.spillBytesRead = spillBytesRead;
    }

    public void setMutationCount(long mutationCount) {
        this.mutationCount = mutationCount;
    }

    public void setJobDuration(long jobDuration) {
        this.jobDuration = jobDuration;
    }

    public void setBufferCacheHitRatio(double bufferCacheHitRatio) {
        this.bufferCacheHitRatio = bufferCacheHitRatio;
    }

    public double getBufferCacheHitRatio() {
        return bufferCacheHitRatio;
    }

    public void setBufferCachePageReadCount(long bufferCachePageReadCount) {
        this.bufferCachePageReadCount = bufferCachePageReadCount;
    }

    public long getBufferCachePageReadCount() {
        return bufferCachePageReadCount;
    }

    public void setCloudReadRequestsCount(long cloudReadRequestsCount) {
        this.cloudReadRequestsCount = cloudReadRequestsCount;
    }

    public long getCloudReadRequestsCount() {
        return cloudReadRequestsCount;
    }

    public void setCloudPagesReadCount(long cloudPagesReadCount) {
        this.cloudPagesReadCount = cloudPagesReadCount;
    }

    public long getCloudPagesReadCount() {
        return cloudPagesReadCount;
    }

    public void setCloudPagesPersistedCount(long cloudPagesPersistedCount) {
        this.cloudPagesPersistedCount = cloudPagesPersistedCount;
    }

    public long getCloudPagesPersistedCount() {
        return cloudPagesPersistedCount;
    }

    public void setWarnings(Set<Warning> warnings) {
        this.warnings = warnings;
    }

    /**
     * Sets the count of all warnings generated including unreported ones.
     */
    public void setTotalWarningsCount(long totalWarningsCount) {
        this.totalWarningsCount = totalWarningsCount;
    }

    public long getJobDuration() {
        return jobDuration;
    }

    public void setJobProfile(ObjectNode profile) {
        this.profile = profile;
    }

    public ObjectNode getJobProfile() {
        return profile;
    }

    /**
     * @return The reported warnings.
     */
    public Set<Warning> getWarnings() {
        return warnings;
    }

    /**
     * @return Total count of all warnings generated including unreported ones.
     */
    public long getTotalWarningsCount() {
        return totalWarningsCount;
    }

    @Override
    public void setOutputTypes(List<Object> typeList) {
        this.outputTypes = typeList;
    }

    public List<Object> getOutputTypes() {
        return outputTypes;
    }

    public long getQueueWaitTimeNanos() {
        return queueWaitTimeInNanos;
    }

    public void setQueueWaitTimeNanos(long queueWaitTimeNanos) {
        this.queueWaitTimeInNanos = queueWaitTimeNanos;
    }

    public void setResultCount(long resultCount) {
        this.resultCount = resultCount;
    }

    public long getResultCount() {
        return resultCount;
    }

    public long getCompileTimeNanos() {
        return compileTime;
    }

    public void setCompileTimeNanos(long compileTimeNanos) {
        this.compileTime = compileTimeNanos;
    }

    public long getCreateTimeMillis() {
        return createTime;
    }

    public void setCreateTimeMillis(long createTimeMillis) {
        this.createTime = createTimeMillis;
    }

    public long getEndTimeMillis() {
        return endTime;
    }

    public void setEndTimeMillis(long endTimeMillis) {
        this.endTime = endTimeMillis;
    }

    public boolean isResultSetOrdered() {
        return resultSetOrdered;
    }

    public void setResultSetOrdered(boolean resultSetOrdered) {
        this.resultSetOrdered = resultSetOrdered;
    }

    public boolean isCachedPlan() {
        return cachedPlan;
    }

    public void setCachedPlan(boolean cachedPlan) {
        this.cachedPlan = cachedPlan;
    }

    @Override
    public String toString() {
        return "ResultMetadata{" + "format=" + format + ", jobDuration=" + jobDuration + ", processedObjects="
                + processedObjects + ", diskIoCount=" + diskIoCount + '}';
    }
}
