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

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.rmi.RemoteException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.asterix.common.api.IResponsePrinter;
import org.apache.asterix.common.exceptions.ACIDException;
import org.apache.asterix.common.exceptions.AsterixException;
import org.apache.asterix.common.metadata.Namespace;
import org.apache.asterix.lang.common.base.Statement;
import org.apache.asterix.lang.common.statement.Query;
import org.apache.asterix.metadata.declared.MetadataProvider;
import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.translator.CompiledStatements.ICompiledDmlStatement;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.api.client.IClusterInfoCollector;
import org.apache.hyracks.api.client.IHyracksClientConnection;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.job.JobSpecification;
import org.apache.hyracks.api.result.ResultSetId;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * An interface that takes care of executing a list of statements that are submitted through an Asterix API
 */
public interface IStatementExecutor {

    /**
     * Specifies result delivery of executed statements
     */
    enum ResultDelivery {
        /**
         * Results are returned with the first response
         */
        IMMEDIATE("immediate"),
        /**
         * Results are produced completely, but only a result handle is returned
         */
        DEFERRED("deferred"),
        /**
         * A result handle is returned before the resutlts are complete
         */
        ASYNC("async");

        private static final Map<String, ResultDelivery> deliveryNames =
                Collections.unmodifiableMap(Arrays.stream(ResultDelivery.values())
                        .collect(Collectors.toMap(ResultDelivery::getName, Function.identity())));
        private final String name;

        ResultDelivery(String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }

        public static ResultDelivery fromName(String name) {
            return deliveryNames.get(name);
        }
    }

    class ResultMetadata implements Serializable {
        private static final long serialVersionUID = 3L;

        private final List<ResultSetInfo> resultSets = new ArrayList<>();

        private final List<StatementInfo> statements = new ArrayList<>();

        /** Null when sent by a node that predates them, which adds none. */
        private LinkedHashMap<String, String> responseFields;
        private LinkedHashMap<String, String> responseMetrics;

        public List<ResultSetInfo> getResultSets() {
            return resultSets;
        }

        /** One entry per statement that ran, in execution order, including statements with no result. */
        public List<StatementInfo> getStatements() {
            return statements;
        }

        /**
         * Top-level fields an extension statement adds to the response, by name, each value already in JSON. They
         * belong to the request, even one reported statement by statement. They come before the signature when the
         * request has a result and is not reported statement by statement, and after the status otherwise,
         * including when the request fails. As a failed request reports them too, a statement adds only what holds
         * whether or not the request goes on to fail.
         */
        public Map<String, String> getResponseFields() {
            if (responseFields == null) {
                responseFields = new LinkedHashMap<>();
            }
            return responseFields;
        }

        /**
         * Metrics an extension statement adds, printed after the standard ones; each value already in JSON. Reported
         * when the request fails too, as the fields are.
         */
        public Map<String, String> getResponseMetrics() {
            if (responseMetrics == null) {
                responseMetrics = new LinkedHashMap<>();
            }
            return responseMetrics;
        }
    }

    /**
     * EXPLAIN and ADVISE are flags the parser sets on a query rather than kinds of their own, so a statement that only
     * explains its plan is a {@link Statement.Kind#QUERY} like any other. Whatever reports a statement has to ask.
     */
    static boolean isExplainQuery(Statement stmt) {
        return stmt.getKind() == Statement.Kind.QUERY && ((Query) stmt).isExplain();
    }

    /** Whether this statement is a query that only advises on indexes; see {@link #isExplainQuery(Statement)}. */
    static boolean isAdviseQuery(Statement stmt) {
        return stmt.getKind() == Statement.Kind.QUERY && ((Query) stmt).isAdvise();
    }

    /** What one statement produced. Filled in on the CC, carried to the NC on the request's result metadata. */
    class StatementInfo implements Serializable {
        private static final long serialVersionUID = 1L;

        /** Position among the statements the client sent, counting from 1. */
        private final int position;
        private final Statement.Kind kind;
        /** Names an extension statement, whose kind does not; null otherwise. */
        private final String name;
        private ResultSetInfo resultSet;
        private ExecutionPlans plans;
        /** The statement's own text */
        private String text;
        private Stats stats;
        private Throwable error;
        /** Records whether this statement only explains or advises, which its kind does not say. */
        private final boolean explain;
        private final boolean advise;
        private final List<Warning> warnings = new ArrayList<>();

        public StatementInfo(int position, Statement.Kind kind, String name, boolean explain, boolean advise) {
            this.position = position;
            this.kind = kind;
            this.name = name;
            this.explain = explain;
            this.advise = advise;
        }

        public int getPosition() {
            return position;
        }

        public Statement.Kind getKind() {
            return kind;
        }

        public String getName() {
            return name;
        }

        public boolean isExplain() {
            return explain;
        }

        public boolean isAdvise() {
            return advise;
        }

        public String getText() {
            return text;
        }

        public void setText(String text) {
            this.text = text;
        }

        public ResultSetInfo getResultSet() {
            return resultSet;
        }

        public void setResultSet(ResultSetInfo resultSet) {
            this.resultSet = resultSet;
        }

        public ExecutionPlans getPlans() {
            return plans;
        }

        public void setPlans(ExecutionPlans plans) {
            this.plans = plans;
        }

        public Stats getStats() {
            return stats;
        }

        public void setStats(Stats stats) {
            this.stats = stats;
        }

        public Throwable getError() {
            return error;
        }

        public void setError(Throwable error) {
            this.error = error;
        }

        /** The warnings this statement raised, up to its max-warnings budget: the parser's first. */
        public List<Warning> getWarnings() {
            return warnings;
        }

        public void addWarnings(Collection<Warning> statementWarnings) {
            warnings.addAll(statementWarnings);
        }

        @Override
        public String toString() {
            return "StatementInfo{position=" + position + ", kind=" + kind + ", name=" + name + ", resultSet="
                    + resultSet + ", error="
                    + (error != null ? error.getClass().getName() + ": " + error.getMessage() : "null") + '}';
        }
    }

    class ResultSetInfo implements Serializable {
        private static final long serialVersionUID = 1L;

        private final JobId jobId;
        private final ResultSetId resultSetId;
        private final ARecordType recordType;

        public ResultSetInfo(JobId jobId, ResultSetId resultSetId, ARecordType recordType) {
            this.jobId = jobId;
            this.resultSetId = resultSetId;
            this.recordType = recordType;
        }

        public JobId getJobId() {
            return jobId;
        }

        public ResultSetId getResultSetId() {
            return resultSetId;
        }

        public ARecordType getRecordType() {
            return recordType;
        }
    }

    class Stats implements Serializable {
        private static final long serialVersionUID = 6834062614264666810L;

        public enum ProfileType {
            COUNTS("counts"),
            FULL("timings"),
            NONE("off");

            private static final Map<String, ProfileType> profileNames = Collections.unmodifiableMap(Arrays
                    .stream(ProfileType.values()).collect(Collectors.toMap(ProfileType::getName, Function.identity())));
            private final String name;

            ProfileType(String name) {
                this.name = name;
            }

            public String getName() {
                return name;
            }

            public static ProfileType fromName(String name) {
                return profileNames.get(name);
            }
        }

        private long count;
        private long size;
        private long processedObjects;
        private long queueWaitTime;
        private Profile profile;
        private ProfileType profileType;
        private long totalWarningsCount;
        private long compileTime;
        private double bufferCacheHitRatio;
        private long bufferCachePageReadCount;
        private long cloudReadRequestsCount;
        private long cloudPagesReadCount;
        private long cloudPagesPersistedCount;
        private boolean cachedPlan;
        private long mutationCount;
        // tells a statement that wrote nothing from one that is not DML
        private int mutationJobs;
        private long lockWaitTime;
        private long listedFiles;
        private long filteredFiles;
        private long spillBytesWritten;
        private long spillBytesRead;
        // the stats of the statement being run: every figure recorded here is recorded there as well
        private transient Stats statement;

        /** Starts a statement of this request. It gets stats of its own, holding what is recorded until it ends. */
        public void beginStatement() {
            statement = new Stats();
            statement.profileType = profileType;
            statement.bufferCacheHitRatio = Double.NaN; // as for a job that read no page; a job sets its own
        }

        /** Ends the statement begun last. Returns what it recorded, null where none was begun. */
        public Stats endStatement() {
            Stats ended = statement;
            statement = null;
            return ended;
        }

        public long getCount() {
            return count;
        }

        public void setCount(long count) {
            if (statement != null) {
                statement.count += count - this.count;
            }
            this.count = count;
        }

        public long getSize() {
            return size;
        }

        public void setSize(long size) {
            if (statement != null) {
                statement.size += size - this.size;
            }
            this.size = size;
        }

        public long getQueueWaitTimeNanos() {
            return queueWaitTime;
        }

        public long getProcessedObjects() {
            return processedObjects;
        }

        public void setProcessedObjects(long processedObjects) {
            if (statement != null) {
                statement.processedObjects = processedObjects;
            }
            this.processedObjects = processedObjects;
        }

        /** @return the records written by the DML run so far, negative if none ran */
        public long getMutationCount() {
            return mutationJobs > 0 ? mutationCount : -1;
        }

        /** Adds the records written by a DML job. */
        public void addMutationCount(long count) {
            if (statement != null) {
                statement.mutationCount += count;
                statement.mutationJobs++;
            }
            mutationCount += count;
            mutationJobs++;
        }

        /** @return the time spent waiting for metadata and compilation locks so far, in nanoseconds */
        public long getLockWaitTimeNanos() {
            return lockWaitTime;
        }

        /** Adds the time a statement spent waiting for its metadata and compilation locks. */
        public void addLockWaitTimeNanos(long lockWaitTimeNanos) {
            if (statement != null) {
                statement.lockWaitTime += lockWaitTimeNanos;
            }
            lockWaitTime += lockWaitTimeNanos;
        }

        /** @return the files listing external stores returned so far, before any was filtered out */
        public long getListedFiles() {
            return listedFiles;
        }

        /** @return the files listing external stores filtered out so far */
        public long getFilteredFiles() {
            return filteredFiles;
        }

        /** Adds the files a statement's listing of external stores returned, and those it filtered out. */
        public void addListing(long listedFiles, long filteredFiles) {
            if (statement != null) {
                statement.listedFiles += listedFiles;
                statement.filteredFiles += filteredFiles;
            }
            this.listedFiles += listedFiles;
            this.filteredFiles += filteredFiles;
        }

        public long getSpillBytesWritten() {
            return spillBytesWritten;
        }

        public long getSpillBytesRead() {
            return spillBytesRead;
        }

        public void addSpill(long spillBytesWritten, long spillBytesRead) {
            if (statement != null) {
                statement.spillBytesWritten += spillBytesWritten;
                statement.spillBytesRead += spillBytesRead;
            }
            this.spillBytesWritten += spillBytesWritten;
            this.spillBytesRead += spillBytesRead;
        }

        public long getTotalWarningsCount() {
            return totalWarningsCount;
        }

        /** Replaces the count, for a caller that knows the request's warnings better than its running total. */
        public void setTotalWarningsCount(long totalWarningsCount) {
            if (statement != null) {
                statement.totalWarningsCount += totalWarningsCount - this.totalWarningsCount;
            }
            this.totalWarningsCount = totalWarningsCount;
        }

        public void updateTotalWarningsCount(long delta) {
            if (delta <= Long.MAX_VALUE - totalWarningsCount) {
                if (statement != null) {
                    statement.totalWarningsCount += delta;
                }
                totalWarningsCount += delta;
            }
        }

        public void setQueueWaitTimeNanos(long queueWaitTimeNanos) {
            if (statement != null) {
                statement.queueWaitTime = queueWaitTimeNanos;
            }
            this.queueWaitTime = queueWaitTimeNanos;
        }

        public void setJobProfile(ObjectNode profile) {
            Profile jobProfile = new Profile(profile);
            if (statement != null) {
                statement.profile = jobProfile;
            }
            this.profile = jobProfile;
        }

        public ObjectNode getJobProfile() {
            return profile != null ? profile.getProfile() : null;
        }

        public ProfileType getProfileType() {
            return profileType;
        }

        public void setProfileType(ProfileType profileType) {
            this.profileType = profileType;
        }

        public void setCompileTimeNanos(long compileTimeNanos) {
            if (statement != null) {
                statement.compileTime = compileTimeNanos;
            }
            this.compileTime = compileTimeNanos;
        }

        public long getCompileTimeNanos() {
            return compileTime;
        }

        public void setBufferCacheHitRatio(double bufferCacheHitRatio) {
            if (statement != null) {
                statement.bufferCacheHitRatio = bufferCacheHitRatio;
            }
            this.bufferCacheHitRatio = bufferCacheHitRatio;
        }

        public double getBufferCacheHitRatio() {
            return bufferCacheHitRatio;
        }

        public void setBufferCachePageReadCount(long bufferCachePageReadCount) {
            if (statement != null) {
                statement.bufferCachePageReadCount = bufferCachePageReadCount;
            }
            this.bufferCachePageReadCount = bufferCachePageReadCount;
        }

        public long getBufferCachePageReadCount() {
            return bufferCachePageReadCount;
        }

        public void setCloudReadRequestsCount(long cloudReadRequestsCount) {
            if (statement != null) {
                statement.cloudReadRequestsCount = cloudReadRequestsCount;
            }
            this.cloudReadRequestsCount = cloudReadRequestsCount;
        }

        public long getCloudReadRequestsCount() {
            return cloudReadRequestsCount;
        }

        public void setCloudPagesReadCount(long cloudPagesReadCount) {
            if (statement != null) {
                statement.cloudPagesReadCount = cloudPagesReadCount;
            }
            this.cloudPagesReadCount = cloudPagesReadCount;
        }

        public long getCloudPagesReadCount() {
            return cloudPagesReadCount;
        }

        public void setCloudPagesPersistedCount(long cloudPagesPersistedCount) {
            if (statement != null) {
                statement.cloudPagesPersistedCount = cloudPagesPersistedCount;
            }
            this.cloudPagesPersistedCount = cloudPagesPersistedCount;
        }

        public long getCloudPagesPersistedCount() {
            return cloudPagesPersistedCount;
        }

        public boolean isCachedPlan() {
            return cachedPlan;
        }

        public void setCachedPlan(boolean cachedPlan) {
            if (statement != null) {
                statement.cachedPlan = cachedPlan;
            }
            this.cachedPlan = cachedPlan;
        }
    }

    class Profile implements Serializable {
        private static final long serialVersionUID = 4813321148252768376L;

        private transient ObjectNode profile;

        public Profile(ObjectNode profile) {
            this.profile = profile;
        }

        private void writeObject(ObjectOutputStream out) throws IOException {
            ObjectMapper om = new ObjectMapper();
            byte[] bytes = om.writeValueAsBytes(profile);
            out.writeInt(bytes.length);
            out.write(bytes);
        }

        private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
            ObjectMapper om = new ObjectMapper();
            int length = in.readInt();
            profile = (ObjectNode) om.readTree(in.readNBytes(length));
        }

        public ObjectNode getProfile() {
            return profile;
        }
    }

    class StatementProperties implements Serializable {
        private static final long serialVersionUID = -1L;

        private Statement.Kind kind;
        private String name;
        private boolean explain;
        private boolean advise;
        private int categories;

        public Statement.Kind getKind() {
            return kind;
        }

        public void setKind(Statement.Kind kind) {
            this.kind = kind;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public boolean isExplain() {
            return explain;
        }

        public boolean isAdvise() {
            return advise;
        }

        /** Records whether this statement only explains or advises, which its kind does not say. */
        public void setQueryFlags(Statement stmt) {
            setQueryFlags(isExplainQuery(stmt), isAdviseQuery(stmt));
        }

        public void setQueryFlags(boolean explain, boolean advise) {
            this.explain = explain;
            this.advise = advise;
        }

        public boolean isValid() {
            return kind != null && (kind != Statement.Kind.EXTENSION || name != null);
        }

        /**
         * @return the {@link Statement.Category} of each of the request's statements, OR-ed together; 0 when the
         *         request's statements were never parsed
         */
        public int getCategories() {
            return categories;
        }

        public void setCategories(int categories) {
            this.categories = categories;
        }

        @Override
        public String toString() {
            return Statement.Kind.EXTENSION == kind ? String.valueOf(name) : String.valueOf(kind);
        }
    }

    /**
     * Compiles and executes a list of statements
     *
     * @param hcc
     * @param requestParameters
     * @throws Exception
     */
    void compileAndExecute(IHyracksClientConnection hcc, IRequestParameters requestParameters) throws Exception;

    /**
     * rewrites and compiles query into a hyracks job specifications
     *
     * @param clusterInfoCollector
     *            The cluster info collector
     * @param metadataProvider
     *            The metadataProvider used to access metadata and build runtimes
     * @param query
     *            The query to be compiled
     * @param dmlStatement
     *            The data modification statement when the query results in a modification to a dataset
     * @param statementParameters
     *            Statement parameters
     * @param requestParameters
     *            The request parameters
     * @return the compiled {@code JobSpecification}
     * @throws AsterixException
     * @throws RemoteException
     * @throws AlgebricksException
     * @throws ACIDException
     */
    JobSpecification rewriteCompileQuery(IClusterInfoCollector clusterInfoCollector, MetadataProvider metadataProvider,
            Query query, ICompiledDmlStatement dmlStatement, Map<String, IAObject> statementParameters,
            IRequestParameters requestParameters) throws RemoteException, AlgebricksException, ACIDException;

    Namespace getActiveNamespace(Namespace namespace);

    /**
     * Gets the execution plans that are generated during query compilation
     *
     * @return the executions plans
     */
    ExecutionPlans getExecutionPlans();

    /**
     * Gets the response printer
     *
     * @return the responer printer
     */
    IResponsePrinter getResponsePrinter();

    /**
     * Gets the warnings generated during compiling and executing a request up to the max number argument.
     */
    void getWarnings(Collection<? super Warning> outWarnings, long maxWarnings);
}
