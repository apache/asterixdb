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
package org.apache.asterix.common.config;

import static org.apache.asterix.common.config.OptimizationConfUtil.MIN_FRAME_LIMIT_FOR_GROUP_BY;
import static org.apache.asterix.common.config.OptimizationConfUtil.MIN_FRAME_LIMIT_FOR_JOIN;
import static org.apache.asterix.common.config.OptimizationConfUtil.MIN_FRAME_LIMIT_FOR_SORT;
import static org.apache.asterix.common.config.OptimizationConfUtil.MIN_FRAME_LIMIT_FOR_WINDOW;
import static org.apache.hyracks.control.common.config.OptionTypes.BOOLEAN;
import static org.apache.hyracks.control.common.config.OptionTypes.INTEGER;
import static org.apache.hyracks.control.common.config.OptionTypes.LONG_BYTE_UNIT;
import static org.apache.hyracks.control.common.config.OptionTypes.NONNEGATIVE_INTEGER;
import static org.apache.hyracks.control.common.config.OptionTypes.POSITIVE_INTEGER;
import static org.apache.hyracks.control.common.config.OptionTypes.POSITIVE_INTEGER_BYTE_UNIT;
import static org.apache.hyracks.control.common.config.OptionTypes.POSITIVE_LONG_BYTE_UNIT;
import static org.apache.hyracks.control.common.config.OptionTypes.STRING;
import static org.apache.hyracks.control.common.config.OptionTypes.getRangedIntegerType;
import static org.apache.hyracks.util.StorageUtil.StorageUnit.KILOBYTE;
import static org.apache.hyracks.util.StorageUtil.StorageUnit.MEGABYTE;

import org.apache.hyracks.algebricks.core.config.AlgebricksConfig;
import org.apache.hyracks.api.config.IOption;
import org.apache.hyracks.api.config.IOptionType;
import org.apache.hyracks.api.config.Section;
import org.apache.hyracks.util.StorageUtil;

public class CompilerProperties extends AbstractProperties {

    public enum Option implements IOption {
        COMPILER_SORTMEMORY(
                POSITIVE_LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(32L, MEGABYTE),
                "The memory budget (in bytes) for a sort operator instance in a partition"),
        COMPILER_JOINMEMORY(
                POSITIVE_LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(32L, MEGABYTE),
                "The memory budget (in bytes) for a join operator instance in a partition"),
        COMPILER_GROUPMEMORY(
                POSITIVE_LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(32L, MEGABYTE),
                "The memory budget (in bytes) for a group by operator instance in a partition"),
        COMPILER_WINDOWMEMORY(
                POSITIVE_LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(32L, MEGABYTE),
                "The memory budget (in bytes) for a window operator instance in a partition"),
        COMPILER_TEXTSEARCHMEMORY(
                POSITIVE_LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(32L, MEGABYTE),
                "The memory budget (in bytes) for an inverted-index-search operator instance in a partition"),
        COMPILER_CLUSTERBYMEMORY(
                POSITIVE_LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(32L, MEGABYTE),
                "The memory budget (in bytes) for a CLUSTER BY k-means operator instance in a partition"),
        COMPILER_AGGREGATE_DISTINCT_HASH_MEMORY(
                POSITIVE_LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(32L, MEGABYTE),
                "The memory budget (in bytes) for a hash-based distinct aggregate instance in a partition"),
        COMPILER_SKETCH_MEMORY(
                POSITIVE_LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(32L, MEGABYTE),
                "The memory budget (in bytes) for a sketch aggregate instance in a partition"),
        COMPILER_EXTERNALSCANMEMORY(
                POSITIVE_INTEGER_BYTE_UNIT,
                StorageUtil.getIntSizeInBytes(8, KILOBYTE),
                "The memory budget (in bytes) for an external scan operator instance in a partition"),
        COMPILER_FRAMESIZE(
                POSITIVE_INTEGER_BYTE_UNIT,
                StorageUtil.getIntSizeInBytes(32, KILOBYTE),
                "The page size (in bytes) for computation"),
        COMPILER_MIN_SORTMEMORY(
                LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(512, KILOBYTE),
                "The min memory budget (in bytes) for a sort operator instance in a partition"),
        COMPILER_MIN_JOINMEMORY(
                LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(512, KILOBYTE),
                "The min memory budget (in bytes) for a join operator instance in a partition"),
        COMPILER_MIN_GROUPMEMORY(
                LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(512, KILOBYTE),
                "The min memory budget (in bytes) for a group by operator instance in a partition"),
        COMPILER_MIN_WINDOWMEMORY(
                LONG_BYTE_UNIT,
                StorageUtil.getLongSizeInBytes(512, KILOBYTE),
                "The min memory budget (in bytes) for a window operator instance in a partition"),
        COMPILER_PARALLELISM(
                INTEGER,
                COMPILER_PARALLELISM_AS_STORAGE,
                "The degree of parallelism for query "
                        + "execution. Zero means to use the storage parallelism as the query execution parallelism, while "
                        + "other integer values dictate the number of query execution parallel partitions. The system will "
                        + "fall back to use the number of all available CPU cores in the cluster as the degree of parallelism "
                        + "if the number set by a user is too large or too small"),
        COMPILER_SORT_PARALLEL(
                BOOLEAN,
                AlgebricksConfig.SORT_PARALLEL_DEFAULT,
                "Enabling/Disabling full parallel sort"),
        COMPILER_SORT_SAMPLES(
                POSITIVE_INTEGER,
                AlgebricksConfig.SORT_SAMPLES_DEFAULT,
                "The number of samples which parallel sorting should take from each partition"),
        COMPILER_INDEX_COVERING(BOOLEAN, AlgebricksConfig.INDEX_ONLY_DEFAULT, "Enabling/disabling index-only plans"),
        COMPILER_INTERNAL_SANITYCHECK(
                BOOLEAN,
                AlgebricksConfig.SANITYCHECK_DEFAULT,
                "Enable/disable compiler sanity check"),
        COMPILER_EXTERNAL_FIELD_PUSHDOWN(
                BOOLEAN,
                AlgebricksConfig.EXTERNAL_FIELD_PUSHDOWN_DEFAULT,
                "Enable pushdown of field accesses to the external data-scan operator"),
        COMPILER_SUBPLAN_MERGE(
                BOOLEAN,
                AlgebricksConfig.SUBPLAN_MERGE_DEFAULT,
                "Enable merging subplans with other subplans"),
        COMPILER_SUBPLAN_NESTEDPUSHDOWN(
                BOOLEAN,
                AlgebricksConfig.SUBPLAN_NESTEDPUSHDOWN_DEFAULT,
                "When merging subplans into groupby/suplan allow nesting of subplans"),
        COMPILER_MIN_MEMORY_ALLOCATION(
                BOOLEAN,
                AlgebricksConfig.MIN_MEMORY_ALLOCATION_DEFAULT,
                "Enable/disable allocating minimum budget for certain queries"),
        COMPILER_ARRAYINDEX(
                BOOLEAN,
                AlgebricksConfig.ARRAY_INDEX_DEFAULT,
                "Enable/disable using array-indexes in queries"),
        COMPILER_BATCH_LOOKUP(
                BOOLEAN,
                AlgebricksConfig.BATCH_LOOKUP_DEFAULT,
                "Enable/disable batch point-lookups when running queries with secondary indexes"),
        COMPILER_CBO(BOOLEAN, AlgebricksConfig.CBO_DEFAULT, "Set the mode for cost based optimization"),
        COMPILER_CBOTEST(BOOLEAN, AlgebricksConfig.CBO_TEST_DEFAULT, "Set the mode for cost based optimization"),
        COMPILER_CBO_MAXJOINS(
                getRangedIntegerType(1, AlgebricksConfig.CBO_MAX_JOINS_UPPER_BOUND),
                AlgebricksConfig.CBO_MAX_JOINS_DEFAULT,
                "The maximum number of joins for which cost based optimization enumerates join orders"),
        COMPILER_FORCEJOINORDER(
                BOOLEAN,
                AlgebricksConfig.FORCE_JOIN_ORDER_DEFAULT,
                "Set the mode for forcing the join order in a query plan"),
        COMPILER_QUERYPLANSHAPE(
                STRING,
                AlgebricksConfig.QUERY_PLAN_SHAPE_DEFAULT,
                "Set the mode for forcing the shape of the query plan"),
        COMPILER_COLUMN_FILTER(
                BOOLEAN,
                AlgebricksConfig.COLUMN_FILTER_DEFAULT,
                "Enable/disable the use of column min/max filters"),
        COMPILER_RUNTIME_MEMORY_OVERHEAD(
                NONNEGATIVE_INTEGER,
                5,
                "A percentage of the job's required memory to be added to account for runtime memory overhead"),
        COMPILER_COPY_TO_WRITE_BUFFER_SIZE(
                getRangedIntegerType(5, Integer.MAX_VALUE),
                StorageUtil.getIntSizeInBytes(8, StorageUtil.StorageUnit.MEGABYTE),
                "The COPY TO write buffer size in bytes. (default: 8MB, min: 5MB)"),
        COMPILER_MAX_VARIABLE_OCCURRENCES_INLINING(
                getRangedIntegerType(0, Integer.MAX_VALUE),
                128,
                "Maximum occurrences of a variable allowed in an expression for inlining"),
        COMPILER_OPTIMIZE_EXPRESSION_MAX_ARGS(
                getRangedIntegerType(1, Integer.MAX_VALUE),
                AlgebricksConfig.MAX_EXPRESSION_TREE_SIZE_DEFAULT,
                "Avoid costly O(N^2) expression optimization passes (e.g. constant folding, CSE) on large IN-list queries when the number of OR/AND function arguments >= the specified value"),
        COMPILER_EXTRACT_COMMON_EXPRESSION_LIMIT(
                getRangedIntegerType(1, Integer.MAX_VALUE),
                AlgebricksConfig.COMMON_EXPRESSION_LIMIT_DEFAULT,
                "The maximum number of common expressions to extract"),
        COMPILER_ORDERED_FIELDS(BOOLEAN, AlgebricksConfig.ORDERED_FIELDS, "Enable/disable select order list"),
        COMPILER_DELTALAKE_FILESPLITS(BOOLEAN, false, "Enable/disable delta lake file splits"),
        COMPILER_DISJUNCTION_AS_JOIN(
                BOOLEAN,
                AlgebricksConfig.REWRITE_DISJUNCTION_DEFAULT,
                "Rewrite disjunctions to joins in query plans"),
        COMPILER_AGGREGATE_DISTINCT_HASH(
                BOOLEAN,
                AlgebricksConfig.AGGREGATE_DISTINCT_HASH_DEFAULT,
                "When true, a hash-based approach is used to compute aggregate distinct operations"),
        COMPILER_DISJUNCTION_HASH_THRESHOLD(
                getRangedIntegerType(-1, Integer.MAX_VALUE),
                AlgebricksConfig.HASH_BASED_OR_THRESHOLD_DEFAULT,
                "The number of disjunctions after which a hash-based approach is used for evaluating OR operation (-1 disables using the hash-based approach)"),
        COMPILER_PARQUET_FILESPLITS(BOOLEAN, false, "Enable/disable parquet file splits"),
        COMPILER_ICEBERG_ROWFILTER(
                BOOLEAN,
                false,
                "Enable/disable evaluating the pushed-down filter of an Iceberg scan on each row, dropping the rows "
                        + "that fail it before they are converted"),
        COMPILER_HDFS_SPLIT_PARALLELISM(
                INTEGER,
                Runtime.getRuntime().availableProcessors(),
                "Number of threads to use for generating file splits for HDFS files"),
        COMPILER_QUERY_PLAN_CACHE(
                BOOLEAN,
                AlgebricksConfig.QUERY_PLAN_CACHE_DEFAULT,
                "Enable/disable using the query plan cache."),
        COMPILER_INDEX_VECTOR_MAX_NUM_CLUSTERS(
                POSITIVE_INTEGER,
                AlgebricksConfig.DEFAULT_VECTOR_INDEX_MAX_NUM_CLUSTERS,
                "The maximum `num_clusters` a vector index may be created with."),
        COMPILER_SKETCH_THETA_K(
                getRangedIntegerType(16, 1 << 26),
                AlgebricksConfig.SKETCH_THETA_K_DEFAULT,
                "The number of hashes a theta sketch keeps (K)"),
        COMPILER_SKETCH_KLL_K(
                getRangedIntegerType(8, 65535),
                AlgebricksConfig.SKETCH_KLL_K_DEFAULT,
                "The size of a KLL sketch (K)");

        private final IOptionType type;
        private final Object defaultValue;
        private final String description;

        Option(IOptionType type, Object defaultValue, String description) {
            this.type = type;
            this.defaultValue = defaultValue;
            this.description = description;
        }

        @Override
        public Section section() {
            return Section.COMMON;
        }

        @Override
        public String description() {
            return description;
        }

        @Override
        public IOptionType type() {
            return type;
        }

        @Override
        public Object defaultValue() {
            return defaultValue;
        }

        @Override
        public boolean hidden() {
            return this == COMPILER_CBOTEST;
        }
    }

    public static final String COMPILER_FRAMESIZE_KEY = Option.COMPILER_FRAMESIZE.ini();

    public static final String COMPILER_SORTMEMORY_KEY = Option.COMPILER_SORTMEMORY.ini();

    public static final String COMPILER_GROUPMEMORY_KEY = Option.COMPILER_GROUPMEMORY.ini();

    public static final String COMPILER_CLUSTERBYMEMORY_KEY = Option.COMPILER_CLUSTERBYMEMORY.ini();

    public static final String COMPILER_JOINMEMORY_KEY = Option.COMPILER_JOINMEMORY.ini();

    public static final String COMPILER_WINDOWMEMORY_KEY = Option.COMPILER_WINDOWMEMORY.ini();

    public static final String COMPILER_TEXTSEARCHMEMORY_KEY = Option.COMPILER_TEXTSEARCHMEMORY.ini();

    public static final String COMPILER_AGGREGATE_DISTINCT_HASH_MEMORY_KEY =
            Option.COMPILER_AGGREGATE_DISTINCT_HASH_MEMORY.ini();

    public static final String COMPILER_PARALLELISM_KEY = Option.COMPILER_PARALLELISM.ini();

    public static final String COMPILER_SORT_PARALLEL_KEY = Option.COMPILER_SORT_PARALLEL.ini();

    public static final String COMPILER_SORT_SAMPLES_KEY = Option.COMPILER_SORT_SAMPLES.ini();

    public static final String COMPILER_INDEXONLY_KEY = Option.COMPILER_INDEX_COVERING.ini();

    public static final String COMPILER_REWRITE_DISJUNCTION_KEY = Option.COMPILER_DISJUNCTION_AS_JOIN.ini();

    public static final String COMPILER_AGGREGATE_DISTINCT_HASH_KEY = Option.COMPILER_AGGREGATE_DISTINCT_HASH.ini();

    public static final String COMPILER_DISJUNCTION_HASH_THRESHOLD = Option.COMPILER_DISJUNCTION_HASH_THRESHOLD.ini();

    public static final String COMPILER_INTERNAL_SANITYCHECK_KEY = Option.COMPILER_INTERNAL_SANITYCHECK.ini();

    public static final String COMPILER_EXTERNAL_FIELD_PUSHDOWN_KEY = Option.COMPILER_EXTERNAL_FIELD_PUSHDOWN.ini();

    public static final String COMPILER_SUBPLAN_MERGE_KEY = Option.COMPILER_SUBPLAN_MERGE.ini();

    public static final String COMPILER_SUBPLAN_NESTEDPUSHDOWN_KEY = Option.COMPILER_SUBPLAN_NESTEDPUSHDOWN.ini();

    public static final String COMPILER_MIN_MEMORY_ALLOCATION_KEY = Option.COMPILER_MIN_MEMORY_ALLOCATION.ini();

    public static final String COMPILER_ARRAYINDEX_KEY = Option.COMPILER_ARRAYINDEX.ini();

    public static final String COMPILER_EXTERNALSCANMEMORY_KEY = Option.COMPILER_EXTERNALSCANMEMORY.ini();

    public static final String COMPILER_BATCH_LOOKUP_KEY = Option.COMPILER_BATCH_LOOKUP.ini();

    public static final String COMPILER_CBO_KEY = Option.COMPILER_CBO.ini();

    public static final String COMPILER_CBO_TEST_KEY = Option.COMPILER_CBOTEST.ini();

    public static final String COMPILER_CBO_MAXJOINS_KEY = Option.COMPILER_CBO_MAXJOINS.ini();

    public static final String COMPILER_FORCE_JOIN_ORDER_KEY = Option.COMPILER_FORCEJOINORDER.ini();

    public static final String COMPILER_QUERY_PLAN_SHAPE_KEY = Option.COMPILER_QUERYPLANSHAPE.ini();

    public static final String COMPILER_COLUMN_FILTER_KEY = Option.COMPILER_COLUMN_FILTER.ini();

    public static final String COMPILER_MAX_VARIABLE_OCCURRENCES_INLINING_KEY =
            Option.COMPILER_MAX_VARIABLE_OCCURRENCES_INLINING.ini();

    public static final String COMPILER_OPTIMIZE_EXPRESSION_MAX_ARGS_KEY =
            Option.COMPILER_OPTIMIZE_EXPRESSION_MAX_ARGS.ini();

    public static final String COMPILER_EXTRACT_COMMON_EXPRESSION_LIMIT_KEY =
            Option.COMPILER_EXTRACT_COMMON_EXPRESSION_LIMIT.ini();

    public static final String COMPILER_ORDERED_FIELDS_KEY = Option.COMPILER_ORDERED_FIELDS.ini();

    public static final String COMPILER_QUERY_PLAN_CACHE_KEY = Option.COMPILER_QUERY_PLAN_CACHE.ini();

    public static final int COMPILER_PARALLELISM_AS_STORAGE = 0;
    public static final String COMPILER_DELTALAKE_FILESPLITS_KEY = Option.COMPILER_DELTALAKE_FILESPLITS.ini();
    public static final String COMPILER_PARQUET_FILESPLITS_KEY = Option.COMPILER_PARQUET_FILESPLITS.ini();
    public static final String COMPILER_ICEBERG_ROWFILTER_KEY = Option.COMPILER_ICEBERG_ROWFILTER.ini();
    public static final String COMPILER_HDFS_SPLIT_PARALLELISM_KEY = Option.COMPILER_HDFS_SPLIT_PARALLELISM.ini();
    public static final String COMPILER_SKETCH_THETA_K_KEY = Option.COMPILER_SKETCH_THETA_K.ini();
    public static final String COMPILER_SKETCH_KLL_K_KEY = Option.COMPILER_SKETCH_KLL_K.ini();
    public static final String COMPILER_SKETCH_MEMORY_KEY = Option.COMPILER_SKETCH_MEMORY.ini();

    public CompilerProperties(PropertiesAccessor accessor) {
        super(accessor);
    }

    public long getSortMemorySize() {
        return accessor.getLong(Option.COMPILER_SORTMEMORY);
    }

    public long getJoinMemorySize() {
        return accessor.getLong(Option.COMPILER_JOINMEMORY);
    }

    public long getGroupMemorySize() {
        return accessor.getLong(Option.COMPILER_GROUPMEMORY);
    }

    public long getClusterByMemorySize() {
        return accessor.getLong(Option.COMPILER_CLUSTERBYMEMORY);
    }

    public long getWindowMemorySize() {
        return accessor.getLong(Option.COMPILER_WINDOWMEMORY);
    }

    public long getTextSearchMemorySize() {
        return accessor.getLong(Option.COMPILER_TEXTSEARCHMEMORY);
    }

    public long getAggregateDistinctHashMemorySize() {
        return accessor.getLong(Option.COMPILER_AGGREGATE_DISTINCT_HASH_MEMORY);
    }

    public long getSketchMemorySize() {
        return accessor.getLong(Option.COMPILER_SKETCH_MEMORY);
    }

    public int getMinSortMemoryFrames() {
        int numFrames = (int) accessor.getLong(Option.COMPILER_MIN_SORTMEMORY) / getFrameSize();
        return Math.max(numFrames, MIN_FRAME_LIMIT_FOR_SORT);
    }

    public int getMinJoinMemoryFrames() {
        int numFrames = (int) accessor.getLong(Option.COMPILER_MIN_JOINMEMORY) / getFrameSize();
        return Math.max(numFrames, MIN_FRAME_LIMIT_FOR_JOIN);
    }

    public int getMinGroupMemoryFrames() {
        int numFrames = (int) accessor.getLong(Option.COMPILER_MIN_GROUPMEMORY) / getFrameSize();
        return Math.max(numFrames, MIN_FRAME_LIMIT_FOR_GROUP_BY);
    }

    public int getMinWindowMemoryFrames() {
        int numFrames = (int) accessor.getLong(Option.COMPILER_MIN_WINDOWMEMORY) / getFrameSize();
        return Math.max(numFrames, MIN_FRAME_LIMIT_FOR_WINDOW);
    }

    public int getFrameSize() {
        return accessor.getInt(Option.COMPILER_FRAMESIZE);
    }

    public int getParallelism() {
        return accessor.getInt(Option.COMPILER_PARALLELISM);
    }

    public boolean getSortParallel() {
        return accessor.getBoolean(Option.COMPILER_SORT_PARALLEL);
    }

    public int getSortSamples() {
        return accessor.getInt(Option.COMPILER_SORT_SAMPLES);
    }

    public boolean isIndexOnly() {
        return accessor.getBoolean(Option.COMPILER_INDEX_COVERING);
    }

    public boolean rewriteDisjunctionToJoin() {
        return accessor.getBoolean(Option.COMPILER_DISJUNCTION_AS_JOIN);
    }

    public boolean isAggregateDistinctHash() {
        return accessor.getBoolean(Option.COMPILER_AGGREGATE_DISTINCT_HASH);
    }

    public int getHashBasedORThreshold() {
        return accessor.getInt(Option.COMPILER_DISJUNCTION_HASH_THRESHOLD);
    }

    public boolean isSanityCheck() {
        return accessor.getBoolean(Option.COMPILER_INTERNAL_SANITYCHECK);
    }

    public boolean isFieldAccessPushdown() {
        return accessor.getBoolean(Option.COMPILER_EXTERNAL_FIELD_PUSHDOWN);
    }

    public boolean getSubplanMerge() {
        return accessor.getBoolean(Option.COMPILER_SUBPLAN_MERGE);
    }

    public boolean getSubplanNestedPushdown() {
        return accessor.getBoolean(Option.COMPILER_SUBPLAN_NESTEDPUSHDOWN);
    }

    public boolean getMinMemoryAllocation() {
        return accessor.getBoolean(Option.COMPILER_MIN_MEMORY_ALLOCATION);
    }

    public boolean isArrayIndex() {
        return accessor.getBoolean(Option.COMPILER_ARRAYINDEX);
    }

    public int getExternalScanMemorySize() {
        return accessor.getInt(Option.COMPILER_EXTERNALSCANMEMORY);
    }

    public boolean isBatchLookup() {
        return accessor.getBoolean(Option.COMPILER_BATCH_LOOKUP);
    }

    public boolean getCBOMode() {
        return accessor.getBoolean(Option.COMPILER_CBO);
    }

    public boolean getCBOTestMode() {
        return accessor.getBoolean(Option.COMPILER_CBOTEST);
    }

    public int getCBOMaxJoins() {
        return accessor.getInt(Option.COMPILER_CBO_MAXJOINS);
    }

    public boolean getForceJoinOrderMode() {
        return accessor.getBoolean(Option.COMPILER_FORCEJOINORDER);
    }

    public String getQueryPlanShapeMode() {
        String queryPlanShapeMode = accessor.getString(Option.COMPILER_QUERYPLANSHAPE);
        if (!(queryPlanShapeMode.equals(AlgebricksConfig.QUERY_PLAN_SHAPE_ZIGZAG)
                || queryPlanShapeMode.equals(AlgebricksConfig.QUERY_PLAN_SHAPE_LEFTDEEP)
                || queryPlanShapeMode.equals(AlgebricksConfig.QUERY_PLAN_SHAPE_RIGHTDEEP)))
            return AlgebricksConfig.QUERY_PLAN_SHAPE_DEFAULT;
        return queryPlanShapeMode;
    }

    public int getSortMemoryFrames() {
        int numFrames = (int) getSortMemorySize() / getFrameSize();
        return Math.max(numFrames, MIN_FRAME_LIMIT_FOR_SORT);
    }

    public boolean isColumnFilter() {
        return accessor.getBoolean(Option.COMPILER_COLUMN_FILTER);
    }

    public boolean isOrderedFields() {
        return accessor.getBoolean(Option.COMPILER_ORDERED_FIELDS);
    }

    public int getRuntimeMemoryOverheadPercentage() {
        return accessor.getInt(Option.COMPILER_RUNTIME_MEMORY_OVERHEAD);
    }

    public int getCopyToWriteBufferSize() {
        return accessor.getInt(Option.COMPILER_COPY_TO_WRITE_BUFFER_SIZE);
    }

    public int getMaxVariableOccurrencesForInlining() {
        return accessor.getInt(Option.COMPILER_MAX_VARIABLE_OCCURRENCES_INLINING);
    }

    public int getMaxExpressionTreeSize() {
        return accessor.getInt(Option.COMPILER_OPTIMIZE_EXPRESSION_MAX_ARGS);
    }

    public int getCommonExpressionLimit() {
        return accessor.getInt(Option.COMPILER_EXTRACT_COMMON_EXPRESSION_LIMIT);
    }

    public boolean isDeltaLakeFileSplitsEnabled() {
        return accessor.getBoolean(Option.COMPILER_DELTALAKE_FILESPLITS);
    }

    public boolean isParquetFileSplitsEnabled() {
        return accessor.getBoolean(Option.COMPILER_PARQUET_FILESPLITS);
    }

    public boolean isIcebergRowFilterEnabled() {
        return accessor.getBoolean(Option.COMPILER_ICEBERG_ROWFILTER);
    }

    public int getHdfsSplitParallelism() {
        return accessor.getInt(Option.COMPILER_HDFS_SPLIT_PARALLELISM);
    }

    public boolean isQueryPlanCacheEnabled() {
        return accessor.getBoolean(Option.COMPILER_QUERY_PLAN_CACHE);
    }

    public int getVectorIndexMaxNumClusters() {
        return accessor.getInt(Option.COMPILER_INDEX_VECTOR_MAX_NUM_CLUSTERS);
    }

    public int getSketchThetaK() {
        return accessor.getInt(Option.COMPILER_SKETCH_THETA_K);
    }

    public int getSketchKllK() {
        return accessor.getInt(Option.COMPILER_SKETCH_KLL_K);
    }
}
