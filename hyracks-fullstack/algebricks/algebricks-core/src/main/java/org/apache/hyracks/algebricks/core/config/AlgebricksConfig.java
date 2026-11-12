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
package org.apache.hyracks.algebricks.core.config;

import org.apache.hyracks.util.StorageUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class AlgebricksConfig {

    public static final String ALGEBRICKS_LOGGER_NAME = "org.apache.hyracks.algebricks";
    public static final Logger ALGEBRICKS_LOGGER = LogManager.getLogger(ALGEBRICKS_LOGGER_NAME);
    public static final int SORT_SAMPLES_DEFAULT = 100;
    public static final boolean SORT_PARALLEL_DEFAULT = true;
    public static final boolean INDEX_ONLY_DEFAULT = true;
    public static final boolean SANITYCHECK_DEFAULT = false;
    public static final boolean EXTERNAL_FIELD_PUSHDOWN_DEFAULT = true;
    public static final boolean SUBPLAN_MERGE_DEFAULT = true;
    public static final boolean SUBPLAN_NESTEDPUSHDOWN_DEFAULT = true;
    public static final boolean MIN_MEMORY_ALLOCATION_DEFAULT = true;
    public static final boolean ARRAY_INDEX_DEFAULT = true;
    public static final boolean CBO_DEFAULT = true;
    public static final boolean CBO_TEST_DEFAULT = false;
    public static final int CBO_MAX_JOINS_DEFAULT = 15;
    public static final int CBO_MAX_JOINS_UPPER_BOUND = 19;
    public static final boolean FORCE_JOIN_ORDER_DEFAULT = false;
    public static final boolean REWRITE_DISJUNCTION_DEFAULT = false;
    public static final boolean AGGREGATE_DISTINCT_HASH_DEFAULT = true;
    public static final String QUERY_PLAN_SHAPE_ZIGZAG = "zigzag";
    public static final String QUERY_PLAN_SHAPE_LEFTDEEP = "leftdeep";
    public static final String QUERY_PLAN_SHAPE_RIGHTDEEP = "rightdeep";
    public static final String QUERY_PLAN_SHAPE_DEFAULT = QUERY_PLAN_SHAPE_ZIGZAG;
    public static final int EXTERNAL_SCAN_BUFFER_SIZE =
            StorageUtil.getIntSizeInBytes(8, StorageUtil.StorageUnit.KILOBYTE);
    public static final boolean BATCH_LOOKUP_DEFAULT = true;
    public static final boolean COLUMN_FILTER_DEFAULT = true;
    public static final boolean ORDERED_FIELDS = true;
    public static final int MAX_VARIABLE_OCCURRENCES_INLINING_DEFAULT = 128;
    public static final int HASH_BASED_OR_THRESHOLD_DEFAULT = 40;
    public static final int MAX_EXPRESSION_TREE_SIZE_DEFAULT = 100;
    public static final int COMMON_EXPRESSION_LIMIT_DEFAULT = 100;
    public static final int HDFS_SPLIT_PARALLEL_DEFAULT = Runtime.getRuntime().availableProcessors();
    public static final boolean QUERY_PLAN_CACHE_DEFAULT = true;
    // a theta sketch of K can use 16 * K bytes, so the default K's sketch can use one default frame (32 KB), and the
    // sketch a step sends on (at most 8 * K bytes plus a header) fits in that frame
    public static final int SKETCH_THETA_K_DEFAULT = 2048;
    // the sketch library's own default: a rank error of about 1.33%, for a sketch of up to about 9 KB
    public static final int SKETCH_KLL_K_DEFAULT = 200;
    /**
     * Ceiling on {@code num_clusters}: the k-means that trains the index holds every centroid in memory,
     * so the cluster count is what bounds the memory a build takes. A backstop rather than a
     * recommendation — a build normally uses sqrt(rows per storage partition), far below this.
     */
    public static final int DEFAULT_VECTOR_INDEX_MAX_NUM_CLUSTERS = 65536;
}
