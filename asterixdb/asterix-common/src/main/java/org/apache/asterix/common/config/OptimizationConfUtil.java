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

import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.LongUnaryOperator;
import java.util.stream.Collectors;

import org.apache.asterix.common.exceptions.AsterixException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.AbstractGroupByPOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.AbstractJoinPOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.AbstractStableSortPOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.WindowPOperator;
import org.apache.hyracks.algebricks.core.rewriter.base.PhysicalOptimizationConfig;
import org.apache.hyracks.api.config.IOption;
import org.apache.hyracks.api.config.IOptionType;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.control.common.config.OptionTypes;

public class OptimizationConfUtil {

    public static final int MIN_FRAME_LIMIT_FOR_SORT = AbstractStableSortPOperator.MIN_FRAME_LIMIT_FOR_SORT;
    public static final int MIN_FRAME_LIMIT_FOR_GROUP_BY = AbstractGroupByPOperator.MIN_FRAME_LIMIT_FOR_GROUP_BY;
    public static final int MIN_FRAME_LIMIT_FOR_JOIN = AbstractJoinPOperator.MIN_FRAME_LIMIT_FOR_JOIN;
    public static final int MIN_FRAME_LIMIT_FOR_WINDOW = WindowPOperator.MIN_FRAME_LIMIT_FOR_WINDOW;
    public static final int MIN_FRAME_LIMIT_FOR_TEXT_SEARCH = 5; // see InvertedIndexPOperator
    // Declared here rather than on the POperator because asterix-common cannot see asterix-algebra. A CLUSTER BY
    // stage needs a frame for the block it scores, frames for the sort runs its merges spill through (the merger
    // uses framesLimit - 1 as its merge width), and one to write out. Four is the same floor external group-by
    // enforces, and for the same reason.
    public static final int MIN_FRAME_LIMIT_FOR_CLUSTER_BY = 4;

    private OptimizationConfUtil() {
    }

    public static PhysicalOptimizationConfig createPhysicalOptimizationConf(CompilerProperties compilerProperties,
            Map<String, Object> querySpecificConfig, Set<String> parameterNames, SourceLocation sourceLoc)
            throws AlgebricksException {
        int frameSize = getFrameSize(compilerProperties, querySpecificConfig, sourceLoc);
        int sortFrameLimit = getSortNumFrames(compilerProperties, querySpecificConfig, sourceLoc, frameSize);
        int groupFrameLimit = getFrameLimit(CompilerProperties.COMPILER_GROUPMEMORY_KEY,
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_GROUPMEMORY_KEY),
                compilerProperties.getGroupMemorySize(), frameSize, MIN_FRAME_LIMIT_FOR_GROUP_BY, sourceLoc);
        int joinFrameLimit = getFrameLimit(CompilerProperties.COMPILER_JOINMEMORY_KEY,
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_JOINMEMORY_KEY),
                compilerProperties.getJoinMemorySize(), frameSize, MIN_FRAME_LIMIT_FOR_JOIN, sourceLoc);
        int windowFrameLimit = getFrameLimit(CompilerProperties.COMPILER_WINDOWMEMORY_KEY,
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_WINDOWMEMORY_KEY),
                compilerProperties.getWindowMemorySize(), frameSize, MIN_FRAME_LIMIT_FOR_WINDOW, sourceLoc);
        int textSearchFrameLimit =
                getTextSearchNumFrames(compilerProperties, frameSize, querySpecificConfig, sourceLoc);
        int clusterByFrameLimit = getFrameLimit(CompilerProperties.COMPILER_CLUSTERBYMEMORY_KEY,
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_CLUSTERBYMEMORY_KEY),
                compilerProperties.getClusterByMemorySize(), frameSize, MIN_FRAME_LIMIT_FOR_CLUSTER_BY, sourceLoc);
        int sortNumSamples = getSortSamples(compilerProperties, querySpecificConfig, sourceLoc);
        boolean fullParallelSort = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_SORT_PARALLEL_KEY,
                compilerProperties.getSortParallel(), sourceLoc);
        boolean indexOnly = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_INDEXONLY_KEY,
                compilerProperties.isIndexOnly(), sourceLoc);
        boolean rewriteOrToJoin = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_REWRITE_DISJUNCTION_KEY,
                compilerProperties.rewriteDisjunctionToJoin(), sourceLoc);
        boolean countDistinctToHash =
                getBoolean(querySpecificConfig, CompilerProperties.COMPILER_AGGREGATE_DISTINCT_HASH_KEY,
                        compilerProperties.isAggregateDistinctHash(), sourceLoc);
        boolean sanityCheck = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_INTERNAL_SANITYCHECK_KEY,
                compilerProperties.isSanityCheck(), sourceLoc);
        boolean externalFieldPushdown =
                getBoolean(querySpecificConfig, CompilerProperties.COMPILER_EXTERNAL_FIELD_PUSHDOWN_KEY,
                        compilerProperties.isFieldAccessPushdown(), sourceLoc);
        boolean subplanMerge = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_SUBPLAN_MERGE_KEY,
                compilerProperties.getSubplanMerge(), sourceLoc);
        boolean subplanNestedPushdown =
                getBoolean(querySpecificConfig, CompilerProperties.COMPILER_SUBPLAN_NESTEDPUSHDOWN_KEY,
                        compilerProperties.getSubplanNestedPushdown(), sourceLoc);
        boolean minMemoryAllocation =
                getBoolean(querySpecificConfig, CompilerProperties.COMPILER_MIN_MEMORY_ALLOCATION_KEY,
                        compilerProperties.getMinMemoryAllocation(), sourceLoc);
        boolean arrayIndex = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_ARRAYINDEX_KEY,
                compilerProperties.isArrayIndex(), sourceLoc);
        int externalScanBufferSize = getExternalScanBufferSize(
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_EXTERNALSCANMEMORY_KEY),
                compilerProperties.getExternalScanMemorySize(), sourceLoc);
        boolean batchLookup = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_BATCH_LOOKUP_KEY,
                compilerProperties.isBatchLookup(), sourceLoc);
        boolean cbo = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_CBO_KEY,
                compilerProperties.getCBOMode(), sourceLoc);
        boolean cboTest = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_CBO_TEST_KEY,
                compilerProperties.getCBOTestMode(), sourceLoc);
        int cboMaxJoins = getCBOMaxJoins(compilerProperties, querySpecificConfig, sourceLoc);
        boolean forceJoinOrder = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_FORCE_JOIN_ORDER_KEY,
                compilerProperties.getForceJoinOrderMode(), sourceLoc);
        String queryPlanShape = getString(querySpecificConfig, CompilerProperties.COMPILER_QUERY_PLAN_SHAPE_KEY,
                compilerProperties.getQueryPlanShapeMode());
        boolean columnFilter = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_COLUMN_FILTER_KEY,
                compilerProperties.isColumnFilter(), sourceLoc);
        int maxVariableOccurrencesForInlining =
                getMaxVariableOccurrencesForInlining(compilerProperties, querySpecificConfig, sourceLoc);
        int maxExpressionTreeSize = getMaxExpressionTreeSize(compilerProperties, querySpecificConfig, sourceLoc);
        int commonExpressionLimitSize =
                getCommonExpressionLimitSize(compilerProperties, querySpecificConfig, sourceLoc);
        boolean orderFields = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_ORDERED_FIELDS_KEY,
                compilerProperties.isOrderedFields(), sourceLoc);
        boolean useFileSplits = getBoolean(querySpecificConfig, CompilerProperties.COMPILER_PARQUET_FILESPLITS_KEY,
                compilerProperties.isParquetFileSplitsEnabled(), sourceLoc);
        int hdfsSplitParallelism = getHdfsSplitParellelism(compilerProperties, querySpecificConfig, sourceLoc);

        PhysicalOptimizationConfig physOptConf = new PhysicalOptimizationConfig();
        physOptConf.setFrameSize(frameSize);
        physOptConf.setMaxFramesExternalSort(sortFrameLimit);
        physOptConf.setMaxFramesExternalGroupBy(groupFrameLimit);
        physOptConf.setMaxFramesForJoin(joinFrameLimit);
        physOptConf.setMaxFramesForWindow(windowFrameLimit);
        physOptConf.setMaxFramesForTextSearch(textSearchFrameLimit);
        physOptConf.setMaxFramesForClusterBy(clusterByFrameLimit);
        physOptConf.setSortParallel(fullParallelSort);
        physOptConf.setSortSamples(sortNumSamples);
        physOptConf.setIndexOnly(indexOnly);
        physOptConf.setRewriteOrToJoin(rewriteOrToJoin);
        physOptConf.setCountDistinctToHash(countDistinctToHash);
        physOptConf.setParquetFileSplit(useFileSplits);
        physOptConf.setHdfsSplitParallelism(hdfsSplitParallelism);
        physOptConf.setSanityCheckEnabled(sanityCheck);
        physOptConf.setExternalFieldPushdown(externalFieldPushdown);
        physOptConf.setSubplanMerge(subplanMerge);
        physOptConf.setSubplanNestedPushdown(subplanNestedPushdown);
        physOptConf.setMinMemoryAllocation(minMemoryAllocation);
        physOptConf.setArrayIndexEnabled(arrayIndex);
        physOptConf.setExternalScanBufferSize(externalScanBufferSize);
        physOptConf.setBatchLookup(batchLookup);
        physOptConf.setCBOMode(cbo);
        physOptConf.setCBOTestMode(cboTest);
        physOptConf.setCBOMaxJoins(cboMaxJoins);
        physOptConf.setForceJoinOrderMode(forceJoinOrder);
        physOptConf.setQueryPlanShapeMode(queryPlanShape);
        physOptConf.setColumnFilter(columnFilter);
        physOptConf.setMinSortFrames(compilerProperties.getMinSortMemoryFrames());
        physOptConf.setMinJoinFrames(compilerProperties.getMinJoinMemoryFrames());
        physOptConf.setMinGroupFrames(compilerProperties.getMinGroupMemoryFrames());
        physOptConf.setMinWindowFrames(compilerProperties.getMinWindowMemoryFrames());
        physOptConf.setMaxVariableOccurrencesForInlining(maxVariableOccurrencesForInlining);
        physOptConf.setMaxExpressionTreeSize(maxExpressionTreeSize);
        physOptConf.setCommonExpressionLimit(commonExpressionLimitSize);
        physOptConf.setOrderFields(orderFields);
        // passed on unparsed, so that only a query that builds that sketch reads it; the job reserves memory for
        // each sketch by the K the query runs with
        Object thetaSketchK = querySpecificConfig.get(CompilerProperties.COMPILER_SKETCH_THETA_K_KEY);
        if (thetaSketchK != null) {
            physOptConf.setExtensionProperty(CompilerProperties.COMPILER_SKETCH_THETA_K_KEY, thetaSketchK);
        }
        Object kllSketchK = querySpecificConfig.get(CompilerProperties.COMPILER_SKETCH_KLL_K_KEY);
        if (kllSketchK != null) {
            physOptConf.setExtensionProperty(CompilerProperties.COMPILER_SKETCH_KLL_K_KEY, kllSketchK);
        }

        // We should have already validated the parameter names at this point...
        Set<String> filteredParameterNames = new HashSet<>(parameterNames);
        filteredParameterNames.removeAll(
                Arrays.stream(CompilerProperties.Option.values()).map(IOption::ini).collect(Collectors.toSet()));
        for (String parameterName : filteredParameterNames) {
            Object parameterValue = querySpecificConfig.get(parameterName);
            if (parameterValue != null) {
                physOptConf.setExtensionProperty(parameterName, parameterValue);
            }
        }
        return physOptConf;
    }

    private static int getFrameSize(CompilerProperties compilerProperties, Map<String, Object> querySpecificConfig,
            SourceLocation sourceLoc) throws AlgebricksException {
        String queryFrameSize = (String) querySpecificConfig.get(CompilerProperties.COMPILER_FRAMESIZE_KEY);
        if (queryFrameSize == null) {
            return compilerProperties.getFrameSize();
        }
        @SuppressWarnings("unchecked")
        IOptionType<Integer> type = CompilerProperties.Option.COMPILER_FRAMESIZE.type();
        try {
            return type.parse(queryFrameSize);
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_ERROR, e, sourceLoc, e.getMessage());
        }
    }

    private static int getExternalScanBufferSize(String externalScanMemorySizeParameter,
            int compilerExternalScanMemorySize, SourceLocation sourceLoc) throws AsterixException {
        @SuppressWarnings("unchecked")
        IOptionType<Integer> intByteParser = CompilerProperties.Option.COMPILER_EXTERNALSCANMEMORY.type();
        try {
            return externalScanMemorySizeParameter != null ? intByteParser.parse(externalScanMemorySizeParameter)
                    : compilerExternalScanMemorySize;
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_ERROR, e, sourceLoc, e.getMessage());
        }
    }

    public static int getSortNumFrames(CompilerProperties compilerProperties, Map<String, Object> querySpecificConfig,
            SourceLocation sourceLoc, int frameSize) throws AlgebricksException {
        return getFrameLimit(CompilerProperties.COMPILER_SORTMEMORY_KEY,
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_SORTMEMORY_KEY),
                compilerProperties.getSortMemorySize(), frameSize, MIN_FRAME_LIMIT_FOR_SORT, sourceLoc);
    }

    public static int getGroupByNumFrames(CompilerProperties compilerProperties,
            Map<String, Object> querySpecificConfig, SourceLocation sourceLoc, int frameSize)
            throws AlgebricksException {
        return getFrameLimit(CompilerProperties.COMPILER_GROUPMEMORY_KEY,
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_GROUPMEMORY_KEY),
                compilerProperties.getGroupMemorySize(), frameSize, MIN_FRAME_LIMIT_FOR_GROUP_BY, sourceLoc);
    }

    public static int getTextSearchNumFrames(CompilerProperties compilerProperties, int frameSize,
            Map<String, Object> querySpecificConfig, SourceLocation sourceLoc) throws AlgebricksException {
        return getFrameLimit(CompilerProperties.COMPILER_TEXTSEARCHMEMORY_KEY,
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_TEXTSEARCHMEMORY_KEY),
                compilerProperties.getTextSearchMemorySize(), frameSize, MIN_FRAME_LIMIT_FOR_TEXT_SEARCH, sourceLoc);
    }

    @SuppressWarnings("squid:S1166") // Either log or rethrow this exception
    private static int getFrameLimit(String parameterName, String parameter, long memBudgetInConfiguration,
            int frameSize, int minFrameLimit, SourceLocation sourceLoc) throws AlgebricksException {
        IOptionType<Long> longBytePropertyInterpreter = OptionTypes.LONG_BYTE_UNIT;
        long memBudget;
        try {
            memBudget = parameter == null ? memBudgetInConfiguration : longBytePropertyInterpreter.parse(parameter);
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_ERROR, e, sourceLoc, e.getMessage());
        }
        int frameLimit = (int) (memBudget / frameSize);
        if (frameLimit < minFrameLimit) {
            throw AsterixException.create(ErrorCode.INVALID_FRAME_BASED_MEMORY_BUDGET, sourceLoc, parameterName,
                    memBudget, frameSize, minFrameLimit, frameSize * minFrameLimit, "bytes");
        }
        // sets the frame limit to the minimum frame limit if the calculated frame limit is too small.
        return Math.max(frameLimit, minFrameLimit);
    }

    @SuppressWarnings("squid:S1166") // Either log or rethrow this exception
    private static int getSortSamples(CompilerProperties compilerProperties, Map<String, Object> querySpecificConfig,
            SourceLocation sourceLoc) throws AsterixException {
        String valueInQuery = (String) querySpecificConfig.get(CompilerProperties.COMPILER_SORT_SAMPLES_KEY);
        try {
            return valueInQuery == null ? compilerProperties.getSortSamples()
                    : OptionTypes.POSITIVE_INTEGER.parse(valueInQuery);
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_BAD_QUERY_PARAMETER_VALUE, e, sourceLoc,
                    CompilerProperties.COMPILER_SORT_SAMPLES_KEY, 1, "samples");
        }
    }

    private static boolean getBoolean(Map<String, Object> queryConfig, String queryConfigKey, boolean defaultValue,
            SourceLocation sourceLoc) throws AsterixException {
        String valueInQuery = (String) queryConfig.get(queryConfigKey);
        if (valueInQuery != null) {
            try {
                return OptionTypes.BOOLEAN.parse(valueInQuery);
            } catch (IllegalArgumentException e) {
                throw AsterixException.create(ErrorCode.COMPILATION_ERROR, e, sourceLoc, e.getMessage());
            }
        }
        return defaultValue;
    }

    private static String getString(Map<String, Object> queryConfig, String queryConfigKey, String defaultValue) {
        String valueInQuery = (String) queryConfig.get(queryConfigKey);
        if (valueInQuery != null) {
            return valueInQuery;
        }
        return defaultValue;
    }

    private static int getMaxVariableOccurrencesForInlining(CompilerProperties compilerProperties,
            Map<String, Object> querySpecificConfig, SourceLocation sourceLoc) throws AsterixException {
        String valueInQuery =
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_MAX_VARIABLE_OCCURRENCES_INLINING_KEY);
        try {
            return valueInQuery == null ? compilerProperties.getMaxVariableOccurrencesForInlining()
                    : OptionTypes.NONNEGATIVE_INTEGER.parse(valueInQuery);
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_ERROR, sourceLoc, e.getMessage());
        }
    }

    private static int getMaxExpressionTreeSize(CompilerProperties compilerProperties,
            Map<String, Object> querySpecificConfig, SourceLocation sourceLoc) throws AsterixException {
        String valueInQuery =
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_OPTIMIZE_EXPRESSION_MAX_ARGS_KEY);
        try {
            return valueInQuery == null ? compilerProperties.getMaxExpressionTreeSize()
                    : OptionTypes.POSITIVE_INTEGER.parse(valueInQuery);
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_ERROR, sourceLoc, e.getMessage());
        }
    }

    private static int getCommonExpressionLimitSize(CompilerProperties compilerProperties,
            Map<String, Object> querySpecificConfig, SourceLocation sourceLoc) throws AsterixException {
        String valueInQuery =
                (String) querySpecificConfig.get(CompilerProperties.COMPILER_EXTRACT_COMMON_EXPRESSION_LIMIT_KEY);
        try {
            return valueInQuery == null ? compilerProperties.getCommonExpressionLimit()
                    : OptionTypes.POSITIVE_INTEGER.parse(valueInQuery);
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_ERROR, sourceLoc, e.getMessage());
        }
    }

    private static int getCBOMaxJoins(CompilerProperties compilerProperties, Map<String, Object> querySpecificConfig,
            SourceLocation sourceLoc) throws AsterixException {
        String valueInQuery = (String) querySpecificConfig.get(CompilerProperties.COMPILER_CBO_MAXJOINS_KEY);
        if (valueInQuery == null) {
            return compilerProperties.getCBOMaxJoins();
        }
        @SuppressWarnings("unchecked")
        IOptionType<Integer> type = CompilerProperties.Option.COMPILER_CBO_MAXJOINS.type();
        try {
            return type.parse(valueInQuery);
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_ERROR, e, sourceLoc, e.getMessage());
        }
    }

    /** Returns {@code compiler.sketch.theta.k}; a sketch of it must fit in {@code compiler.sketch.memory}. */
    public static int getThetaSketchK(CompilerProperties compilerProperties, Map<String, Object> querySpecificConfig,
            SourceLocation sourceLoc) throws AsterixException {
        return getSketchK(compilerProperties, querySpecificConfig, sourceLoc,
                CompilerProperties.Option.COMPILER_SKETCH_THETA_K, compilerProperties.getSketchThetaK(), 16, 1 << 26,
                OptimizationConfUtil::getThetaSketchMemorySize);
    }

    /** Returns {@code compiler.sketch.kll.k}; a sketch of it must fit in {@code compiler.sketch.memory}. */
    public static int getKllSketchK(CompilerProperties compilerProperties, Map<String, Object> querySpecificConfig,
            SourceLocation sourceLoc) throws AsterixException {
        return getSketchK(compilerProperties, querySpecificConfig, sourceLoc,
                CompilerProperties.Option.COMPILER_SKETCH_KLL_K, compilerProperties.getSketchKllK(), 8, 65535,
                OptimizationConfUtil::getKllSketchMemorySize);
    }

    private static int getSketchK(CompilerProperties compilerProperties, Map<String, Object> querySpecificConfig,
            SourceLocation sourceLoc, CompilerProperties.Option kOption, int serviceK, int minK, int maxK,
            LongUnaryOperator memorySize) throws AsterixException {
        String kInQuery = (String) querySpecificConfig.get(kOption.ini());
        String memoryInQuery = (String) querySpecificConfig.get(CompilerProperties.COMPILER_SKETCH_MEMORY_KEY);
        int k;
        try {
            k = kInQuery == null ? serviceK : (Integer) kOption.type().parse(kInQuery);
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_BAD_QUERY_PARAMETER_VALUE, e, sourceLoc, kOption.ini(),
                    minK, "and less than or equal to " + maxK);
        }
        long memory;
        try {
            memory = memoryInQuery == null ? compilerProperties.getSketchMemorySize()
                    : OptionTypes.POSITIVE_LONG_BYTE_UNIT.parse(memoryInQuery);
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_BAD_QUERY_PARAMETER_VALUE, e, sourceLoc,
                    CompilerProperties.COMPILER_SKETCH_MEMORY_KEY, 1, "bytes");
        }
        long needed = memorySize.applyAsLong(k);
        if (needed > memory) {
            throw AsterixException.create(ErrorCode.SKETCH_K_EXCEEDS_MEMORY, sourceLoc, kOption.ini(), k, needed,
                    CompilerProperties.COMPILER_SKETCH_MEMORY_KEY, memory);
        }
        return k;
    }

    /**
     * Returns the most memory, in bytes, a theta sketch asked for {@code k} entries can use: its hash table, and the
     * compact copy of the sketch written when the aggregate finishes.
     */
    public static long getThetaSketchMemorySize(long k) {
        // the sketch library rounds K up to a power of two; its hash table holds up to 2 * K longs, and the compact
        // copy up to K longs after a 24-byte header
        long roundedK = Long.highestOneBit(2 * k - 1);
        return 16L * roundedK + 8L * roundedK + 24;
    }

    /**
     * Returns the most memory, in bytes, a KLL sketch of size {@code k} can use: at most {@code 3 * k + 8 * 61}
     * doubles (level capacities shrink by 2/3 per level, with a floor of 8 items, over at most 61 levels), plus the
     * level array and a header.
     */
    public static long getKllSketchMemorySize(long k) {
        return Double.BYTES * (3L * k + 8L * 61) + Integer.BYTES * 62L + 64L;
    }

    private static int getHdfsSplitParellelism(CompilerProperties compilerProperties,
            Map<String, Object> querySpecificConfig, SourceLocation sourceLoc) throws AsterixException {
        String valueInQuery = (String) querySpecificConfig.get(CompilerProperties.COMPILER_HDFS_SPLIT_PARALLELISM_KEY);
        try {
            return valueInQuery == null ? compilerProperties.getHdfsSplitParallelism()
                    : OptionTypes.POSITIVE_INTEGER.parse(valueInQuery);
        } catch (IllegalArgumentException e) {
            throw AsterixException.create(ErrorCode.COMPILATION_ERROR, sourceLoc, e.getMessage());
        }
    }

}
