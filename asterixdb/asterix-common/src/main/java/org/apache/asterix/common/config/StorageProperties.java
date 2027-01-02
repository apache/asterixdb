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

import static org.apache.hyracks.control.common.config.OptionTypes.BOOLEAN;
import static org.apache.hyracks.control.common.config.OptionTypes.DOUBLE;
import static org.apache.hyracks.control.common.config.OptionTypes.INTEGER;
import static org.apache.hyracks.control.common.config.OptionTypes.INTEGER_BYTE_UNIT;
import static org.apache.hyracks.control.common.config.OptionTypes.LONG;
import static org.apache.hyracks.control.common.config.OptionTypes.LONG_BYTE_UNIT;
import static org.apache.hyracks.control.common.config.OptionTypes.NONNEGATIVE_INTEGER;
import static org.apache.hyracks.control.common.config.OptionTypes.POSITIVE_INTEGER;
import static org.apache.hyracks.control.common.config.OptionTypes.POSITIVE_INTEGER_BYTE_UNIT;
import static org.apache.hyracks.control.common.config.OptionTypes.POSITIVE_LONG_BYTE_UNIT;
import static org.apache.hyracks.control.common.config.OptionTypes.STRING;
import static org.apache.hyracks.control.common.config.OptionTypes.getRangedDoubleType;
import static org.apache.hyracks.control.common.config.OptionTypes.getRangedIntegerType;
import static org.apache.hyracks.control.common.config.OptionTypes.getRangedLongByteUnit;
import static org.apache.hyracks.util.StorageUtil.StorageUnit.KILOBYTE;
import static org.apache.hyracks.util.StorageUtil.StorageUnit.MEGABYTE;

import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.apache.asterix.common.api.INcApplicationContext;
import org.apache.asterix.common.metadata.MetadataIndexImmutableProperties;
import org.apache.asterix.common.utils.PartitioningScheme;
import org.apache.hyracks.api.config.IApplicationConfig;
import org.apache.hyracks.api.config.IOption;
import org.apache.hyracks.api.config.IOptionType;
import org.apache.hyracks.api.config.Section;
import org.apache.hyracks.storage.common.buffercache.IBufferCache;
import org.apache.hyracks.util.MXHelper;
import org.apache.hyracks.util.StorageUtil;

public class StorageProperties extends AbstractProperties {

    public enum Option implements IOption {
        STORAGE_BUFFERCACHE_PAGESIZE(POSITIVE_INTEGER_BYTE_UNIT, StorageUtil.getIntSizeInBytes(128, KILOBYTE)),
        // By default, uses 1/4 of the maximum heap size for read cache, i.e., disk buffer cache.
        STORAGE_BUFFERCACHE_SIZE(POSITIVE_LONG_BYTE_UNIT, MAX_HEAP_BYTES / 4),
        STORAGE_BUFFERCACHE_MAXOPENFILES(NONNEGATIVE_INTEGER, Integer.MAX_VALUE),
        STORAGE_BUFFER_CACHE_MAX_OPEN_DESCRIPTORS(NONNEGATIVE_INTEGER, 0),
        STORAGE_MEMORYCOMPONENT_GLOBALBUDGET(POSITIVE_LONG_BYTE_UNIT, MAX_HEAP_BYTES / 4),
        STORAGE_MEMORYCOMPONENT_PAGESIZE(POSITIVE_INTEGER_BYTE_UNIT, StorageUtil.getIntSizeInBytes(128, KILOBYTE)),
        STORAGE_MEMORYCOMPONENT_NUMCOMPONENTS(POSITIVE_INTEGER, 2),
        STORAGE_MEMORYCOMPONENT_FLUSH_THRESHOLD(getRangedDoubleType(Double.MIN_VALUE, 1.0), 0.9d),
        STORAGE_MEMORYCOMPONENT_MAX_SCHEDULED_FLUSHES(NONNEGATIVE_INTEGER, 0),
        STORAGE_FILTERED_MEMORYCOMPONENT_MAX_SIZE(LONG_BYTE_UNIT, 0L),
        STORAGE_LSM_BLOOMFILTER_FALSEPOSITIVERATE(getRangedDoubleType(Double.MIN_VALUE, 1.0), 0.01d),
        STORAGE_COMPRESSION_BLOCK(STRING, "snappy"),
        STORAGE_DISK_FORCE_BYTES(LONG_BYTE_UNIT, StorageUtil.getLongSizeInBytes(16, MEGABYTE)),
        STORAGE_IO_SCHEDULER(STRING, "greedy"),
        STORAGE_WRITE_RATE_LIMIT(LONG_BYTE_UNIT, 0L),
        STORAGE_MAX_CONCURRENT_FLUSHES_PER_PARTITION(NONNEGATIVE_INTEGER, 1),
        STORAGE_MAX_CONCURRENT_DRAIN_FLUSHES_PER_PARTITION(POSITIVE_INTEGER, 8),
        STORAGE_MAX_SCHEDULED_MERGES_PER_PARTITION(NONNEGATIVE_INTEGER, 8),
        STORAGE_MAX_CONCURRENT_MERGES_PER_PARTITION(NONNEGATIVE_INTEGER, 1),
        STORAGE_GLOBAL_CLEANUP(BOOLEAN, true),
        STORAGE_GLOBAL_CLEANUP_TIMEOUT(POSITIVE_INTEGER, (int) TimeUnit.MINUTES.toSeconds(10)),
        STORAGE_COLUMN_MAX_TUPLE_COUNT(NONNEGATIVE_INTEGER, 15000),
        STORAGE_COLUMN_FREE_SPACE_TOLERANCE(DOUBLE, 0.15d),
        STORAGE_COLUMN_MAX_LEAF_NODE_SIZE(INTEGER_BYTE_UNIT, StorageUtil.getIntSizeInBytes(10, MEGABYTE)),
        STORAGE_FORMAT(STRING, "row"),
        STORAGE_PARTITIONING(STRING, "dynamic"),
        STORAGE_PARTITIONS_COUNT(INTEGER, 8),
        STORAGE_MAX_COMPONENT_SIZE(LONG_BYTE_UNIT, StorageUtil.getLongSizeInBytes(1, StorageUtil.StorageUnit.TERABYTE)),
        STORAGE_COLUMN_BUFFER_SIZE(INTEGER_BYTE_UNIT, StorageUtil.getIntSizeInBytes(4, KILOBYTE)),
        STORAGE_COLUMN_BUFFER_POOL_MAX_MEMORY(
                getRangedLongByteUnit(0, MAX_HEAP_BYTES),
                (Function<IApplicationConfig, Long>) config -> {
                    if (MAX_HEAP_BYTES < SMALL_JVM_HEAP_SIZE) {
                        return StorageUtil.getLongSizeInBytes(100, StorageUtil.StorageUnit.MEGABYTE);
                    }
                    return (long) (0.03 * MAX_HEAP_BYTES);
                }),
        STORAGE_COLUMN_BUFFER_POOL_MAX_SIZE(getRangedIntegerType(1, 50000), 8000),
        STORAGE_COLUMN_BUFFER_ACQUIRE_TIMEOUT(LONG, TimeUnit.SECONDS.toMillis(120)),
        STORAGE_MAX_SAMPLE_LEAF_ATTEMPTS(POSITIVE_INTEGER, 500),
        STORAGE_SAMPLE_LEAF_DRAW_BATCH_SIZE(POSITIVE_INTEGER, 32768),
        STORAGE_COLUMN_COLLAPSE_ENABLED(BOOLEAN, true),
        STORAGE_COLUMN_COLLAPSE_MIN_CHILDREN(POSITIVE_INTEGER, 64),
        STORAGE_COLUMN_COLLAPSE_MIN_COLUMNS(POSITIVE_INTEGER, 1024),
        STORAGE_COLUMN_COLLAPSE_WINDOW_DOCUMENTS(POSITIVE_INTEGER, 32),
        STORAGE_COLUMN_COLLAPSE_WINDOW_NEW_NAMES(POSITIVE_INTEGER, 16),
        STORAGE_COLUMN_COLLAPSE_SLOW_WINDOWS(POSITIVE_INTEGER, 8),
        STORAGE_COLUMN_COLLAPSE_WINDOW_MAX_NEW_NAMES(POSITIVE_INTEGER, 256),
        STORAGE_COLUMN_COLLAPSE_WINDOW_MAX_NEW_COLUMNS(POSITIVE_INTEGER, 256),
        STORAGE_COLUMN_COLLAPSE_GROWING_WINDOWS(POSITIVE_INTEGER, 4),
        STORAGE_COLUMN_COLLAPSE_GROWING_CHILDREN(POSITIVE_INTEGER, 8),
        STORAGE_COLUMN_COLLAPSE_SPARSITY_MIN_ABSENT(getRangedDoubleType(Double.MIN_VALUE, 1.0), 0.9d),
        STORAGE_COLUMN_COLLAPSE_SPARSITY_MIN_FRESH(getRangedDoubleType(Double.MIN_VALUE, 1.0), 0.5d),
        STORAGE_COLUMN_COLLAPSE_SPARSITY_MIN_VISITS(POSITIVE_INTEGER, 8),
        STORAGE_COLUMN_COLLAPSE_PROMOTE_MIN_DENSITY(getRangedDoubleType(Double.MIN_VALUE, 1.0), 0.3d),
        STORAGE_COLUMN_COLLAPSE_PROMOTE_MAX_TOTAL(POSITIVE_INTEGER, 256);

        private final IOptionType interpreter;
        private final Object defaultValue;

        <T> Option(IOptionType<T> interpreter, T defaultValue) {
            this.interpreter = interpreter;
            this.defaultValue = defaultValue;
        }

        <T> Option(IOptionType<T> interpreter, Function<IApplicationConfig, T> defaultOption) {
            this.interpreter = interpreter;
            this.defaultValue = defaultOption;
        }

        @Override
        public Section section() {
            switch (this) {
                case STORAGE_BUFFERCACHE_PAGESIZE:
                case STORAGE_COMPRESSION_BLOCK:
                case STORAGE_LSM_BLOOMFILTER_FALSEPOSITIVERATE:
                case STORAGE_GLOBAL_CLEANUP:
                case STORAGE_GLOBAL_CLEANUP_TIMEOUT:
                case STORAGE_PARTITIONING:
                case STORAGE_PARTITIONS_COUNT:
                case STORAGE_FORMAT:
                case STORAGE_COLUMN_MAX_TUPLE_COUNT:
                case STORAGE_COLUMN_FREE_SPACE_TOLERANCE:
                case STORAGE_COLUMN_MAX_LEAF_NODE_SIZE:
                case STORAGE_MAX_SAMPLE_LEAF_ATTEMPTS:
                case STORAGE_SAMPLE_LEAF_DRAW_BATCH_SIZE:
                    return Section.COMMON;
                default:
                    return Section.NC;
            }
        }

        @Override
        public String description() {
            switch (this) {
                case STORAGE_BUFFERCACHE_PAGESIZE:
                    return "The page size in bytes for pages in the buffer cache";
                case STORAGE_BUFFERCACHE_SIZE:
                    return "The size of memory allocated to the disk buffer cache.  The value should be a multiple"
                            + " of the buffer cache page size.";
                case STORAGE_BUFFERCACHE_MAXOPENFILES:
                    return "The maximum number of open files in the buffer cache";
                case STORAGE_BUFFER_CACHE_MAX_OPEN_DESCRIPTORS:
                    return "The number of OS file descriptors the buffer cache aims to hold at most. Beyond it, the"
                            + " descriptors of the least recently used files with no I/O in progress and no unforced"
                            + " writes are closed, and reopened on their next I/O. 0 means half of the process's"
                            + " maximum number of open files, or unbounded where that limit cannot be determined";
                case STORAGE_MEMORYCOMPONENT_GLOBALBUDGET:
                    return "The size of memory allocated to the memory components.  The value should be a multiple "
                            + "of the memory component page size";
                case STORAGE_MEMORYCOMPONENT_PAGESIZE:
                    return "The page size in bytes for pages allocated to memory components, capped at the buffer "
                            + "cache page size. The largest key an index accepts is just under half of this size, so "
                            + "lowering it can cause keys that were accepted before to be rejected";
                case STORAGE_MEMORYCOMPONENT_NUMCOMPONENTS:
                    return "The number of memory components to be used per lsm index";
                case STORAGE_MEMORYCOMPONENT_MAX_SCHEDULED_FLUSHES:
                    return "The maximum number of scheduled flush operations. 0 means that the value will be "
                            + "calculated as the number of partitions";
                case STORAGE_MEMORYCOMPONENT_FLUSH_THRESHOLD:
                    return "The memory usage threshold when memory components should be flushed";
                case STORAGE_FILTERED_MEMORYCOMPONENT_MAX_SIZE:
                    return "The maximum size of a filtered memory component. 0 means that the memory component "
                            + "does not have a maximum size";
                case STORAGE_LSM_BLOOMFILTER_FALSEPOSITIVERATE:
                    return "The maximum acceptable false positive rate for bloom filters associated with LSM indexes";
                case STORAGE_COMPRESSION_BLOCK:
                    return "The default compression scheme for the storage";
                case STORAGE_WRITE_RATE_LIMIT:
                    return "The maximum disk write rate (bytes/s) for each storage partition (disabled if the provided value <= 0)";
                case STORAGE_DISK_FORCE_BYTES:
                    return "The number of bytes before each disk force (fsync)";
                case STORAGE_IO_SCHEDULER:
                    return "The I/O scheduler for LSM flush and merge operations";
                case STORAGE_MAX_CONCURRENT_FLUSHES_PER_PARTITION:
                    return "The maximum number of concurrently executed flushes per partition (0 means unlimited)";
                case STORAGE_MAX_CONCURRENT_DRAIN_FLUSHES_PER_PARTITION:
                    return "The maximum number of concurrently executed flushes per partition while an operation"
                            + " that is closing waits for the flushes of all of its partitions. Not applied as less"
                            + " than the maximum number of concurrently executed flushes, and limited on cloud"
                            + " storage by the memory their write buffers need";
                case STORAGE_MAX_SCHEDULED_MERGES_PER_PARTITION:
                    return "The maximum number of scheduled merges per partition (0 means unlimited)";
                case STORAGE_MAX_CONCURRENT_MERGES_PER_PARTITION:
                    return "The maximum number of concurrently executed merges per partition (0 means unlimited)";
                case STORAGE_GLOBAL_CLEANUP:
                    return "Indicates whether or not global storage cleanup is performed";
                case STORAGE_GLOBAL_CLEANUP_TIMEOUT:
                    return "The maximum time to wait for nodes to respond to global storage cleanup requests";
                case STORAGE_COLUMN_MAX_TUPLE_COUNT:
                    return "The maximum number of tuples to be stored per a mega leaf page";
                case STORAGE_COLUMN_FREE_SPACE_TOLERANCE:
                    return "The percentage of the maximum tolerable empty space for a physical mega leaf page (e.g.,"
                            + " 0.15 means a physical page with 15% or less empty space is tolerable)";
                case STORAGE_COLUMN_MAX_LEAF_NODE_SIZE:
                    return "The maximum mega leaf node to write during flush and merge operations (default: 10MB)";
                case STORAGE_FORMAT:
                    return "The default storage format (either row or column)";
                case STORAGE_PARTITIONING:
                    return "The storage partitioning scheme (either dynamic or static). This value should not be"
                            + " changed after any dataset has been created";
                case STORAGE_PARTITIONS_COUNT:
                    return "The number of storage partitions to use for static partitioning. This value should not be"
                            + " changed after any dataset has been created";
                case STORAGE_MAX_COMPONENT_SIZE:
                    return "The resultant disk component after a merge must not exceed the specified maximum size.";
                case STORAGE_COLUMN_BUFFER_SIZE:
                    return "The size in bytes of each buffer in the column buffer pool.";
                case STORAGE_COLUMN_BUFFER_POOL_MAX_MEMORY:
                    return "The percentage of the JVM memory allocated to the column buffer pool. This controls the number of the column buffer relative to the total JVM memory.";
                case STORAGE_COLUMN_BUFFER_POOL_MAX_SIZE:
                    return "The maximum number of buffers in the column buffer pool.";
                case STORAGE_COLUMN_BUFFER_ACQUIRE_TIMEOUT:
                    return "The maximum time in milliseconds to wait for acquiring a buffer from the column buffer pool.";
                case STORAGE_MAX_SAMPLE_LEAF_ATTEMPTS:
                    return "The maximum number of attempts to find a random leaf page during B-tree sampling. "
                            + "If exceeded, the sampling operation stops early and returns a smaller sample.";
                case STORAGE_SAMPLE_LEAF_DRAW_BATCH_SIZE:
                    return "The upper bound on the number of random draws performed per refill during B-tree "
                            + "sampling. The effective batch size is the smaller of this value and the sample "
                            + "still outstanding, so it has no effect on a sample smaller than it. It is retained "
                            + "as a resource bound rather than a tuning knob: a sampling cursor allocates draw "
                            + "buffers proportional to the batch size, so this caps them at about 0.5 MB per "
                            + "cursor however large a sample is requested. Lowering it below the sample size only "
                            + "costs I/O locality - batches are always consumed in full, so it cannot affect which "
                            + "tuples the sample contains.";
                case STORAGE_COLUMN_COLLAPSE_ENABLED:
                    return "Whether flushes may collapse an object whose field names keep arriving (ids, timestamps "
                            + "used as keys) into a map node, and promote its dense keys back to columns. Disabling it "
                            + "stops new collapses and promotions; a node that has collapsed stays collapsed, as its "
                            + "components hold its map. A collapsed schema cannot be read by an older version, so "
                            + "once a node collapses, downgrading is no longer possible";
                case STORAGE_COLUMN_COLLAPSE_MIN_CHILDREN:
                    return "The number of fields an object needs before it may collapse, unless it already has "
                            + "storage.column.collapse.min.columns columns";
                case STORAGE_COLUMN_COLLAPSE_MIN_COLUMNS:
                    return "The number of columns under an object that also lets it collapse, whatever its number "
                            + "of fields";
                case STORAGE_COLUMN_COLLAPSE_WINDOW_DOCUMENTS:
                    return "The number of visits of an object over which its new field names are counted";
                case STORAGE_COLUMN_COLLAPSE_WINDOW_NEW_NAMES:
                    return "The number of new field names that make a window count as fast growth";
                case STORAGE_COLUMN_COLLAPSE_SLOW_WINDOWS:
                    return "The number of consecutive windows that each added a field name after which an object "
                            + "collapses";
                case STORAGE_COLUMN_COLLAPSE_WINDOW_MAX_NEW_NAMES:
                    return "The number of new field names that close a window early, as a fast one";
                case STORAGE_COLUMN_COLLAPSE_WINDOW_MAX_NEW_COLUMNS:
                    return "The number of columns created by a window's new field names that close it early, as a "
                            + "fast one";
                case STORAGE_COLUMN_COLLAPSE_GROWING_WINDOWS:
                    return "The number of consecutive fast windows after which an object collapses";
                case STORAGE_COLUMN_COLLAPSE_GROWING_CHILDREN:
                    return "The number of an object's fields that must have started growing before it collapses";
                case STORAGE_COLUMN_COLLAPSE_SPARSITY_MIN_ABSENT:
                    return "The fraction of an object's fields absent from a batch that, with "
                            + "storage.column.collapse.sparsity.min.fresh, collapses it";
                case STORAGE_COLUMN_COLLAPSE_SPARSITY_MIN_FRESH:
                    return "The fraction of the fields present in a batch that must be new in it for the sparsity "
                            + "trigger";
                case STORAGE_COLUMN_COLLAPSE_SPARSITY_MIN_VISITS:
                    return "The number of visits of an object a batch needs before its sparsity is judged";
                case STORAGE_COLUMN_COLLAPSE_PROMOTE_MIN_DENSITY:
                    return "The fraction of a batch's visits of a collapsed object a key must appear in to be "
                            + "given a column of its own again";
                case STORAGE_COLUMN_COLLAPSE_PROMOTE_MAX_TOTAL:
                    return "The number of keys that may ever be promoted out of one collapsed object";
                default:
                    throw new IllegalStateException("NYI: " + this);
            }
        }

        @Override
        public IOptionType type() {
            return interpreter;
        }

        @Override
        public Object defaultValue() {
            return defaultValue;
        }

        @Override
        public String usageDefaultOverride(IApplicationConfig accessor, Function<IOption, String> optionPrinter) {
            return null;
        }

        @Override
        public boolean hidden() {
            switch (this) {
                case STORAGE_GLOBAL_CLEANUP:
                case STORAGE_MAX_SAMPLE_LEAF_ATTEMPTS:
                case STORAGE_SAMPLE_LEAF_DRAW_BATCH_SIZE:
                    return true;
                default:
                    return false;
            }
        }
    }

    public static final long MAX_HEAP_BYTES = Runtime.getRuntime().maxMemory();
    public static final double DRAIN_FLUSH_HEAP_FRACTION = 0.125;
    public static final long SMALL_JVM_HEAP_SIZE = StorageUtil.getByteValue("8 GB");
    private static final int SYSTEM_RESERVED_DATASETS = 0;

    public StorageProperties(PropertiesAccessor accessor) {
        super(accessor);
    }

    public int getBufferCachePageSize() {
        return accessor.getInt(Option.STORAGE_BUFFERCACHE_PAGESIZE);
    }

    public long getBufferCacheSize() {
        return accessor.getLong(Option.STORAGE_BUFFERCACHE_SIZE);
    }

    public int getBufferCacheMaxOpenFiles() {
        return accessor.getInt(Option.STORAGE_BUFFERCACHE_MAXOPENFILES);
    }

    /**
     * @return the configured descriptor bound, or when it is 0, half the process's open file limit, leaving the rest
     *         for sockets, logs and everything else the process opens; {@link Integer#MAX_VALUE} (unbounded) if that
     *         limit cannot be determined
     */
    public int getBufferCacheMaxOpenDescriptors() {
        int configured = accessor.getInt(Option.STORAGE_BUFFER_CACHE_MAX_OPEN_DESCRIPTORS);
        if (configured > 0) {
            return configured;
        }
        long processLimit = MXHelper.getMaxOpenFileCount();
        return processLimit > 1 ? (int) Math.min(processLimit / 2, Integer.MAX_VALUE) : Integer.MAX_VALUE;
    }

    /**
     * @return the configured page size of memory components, capped at the buffer cache page size: the largest key a
     *         tree accepts depends on its page size, so a memory component with larger pages than its disk component
     *         could accept a key that its flush would then reject
     */
    public int getMemoryComponentPageSize() {
        return Math.min(accessor.getInt(Option.STORAGE_MEMORYCOMPONENT_PAGESIZE), getBufferCachePageSize());
    }

    public double getMemoryComponentFlushThreshold() {
        return accessor.getDouble(Option.STORAGE_MEMORYCOMPONENT_FLUSH_THRESHOLD);
    }

    public int getFilteredMemoryComponentMaxNumPages() {
        return (int) (accessor.getLong(Option.STORAGE_FILTERED_MEMORYCOMPONENT_MAX_SIZE)
                / getMemoryComponentPageSize());
    }

    public int getMemoryComponentsNum() {
        return accessor.getInt(Option.STORAGE_MEMORYCOMPONENT_NUMCOMPONENTS);
    }

    public long getMemoryComponentGlobalBudget() {
        return accessor.getLong(Option.STORAGE_MEMORYCOMPONENT_GLOBALBUDGET);
    }

    public double getBloomFilterFalsePositiveRate() {
        return accessor.getDouble(Option.STORAGE_LSM_BLOOMFILTER_FALSEPOSITIVERATE);
    }

    public int getMaxSampleLeafAttempts() {
        return accessor.getInt(Option.STORAGE_MAX_SAMPLE_LEAF_ATTEMPTS);
    }

    /**
     * Upper bound on one batch of random leaf draws during sampling.
     * <p>
     * Both sample cursors size a batch at {@code min(this, outstanding shortfall)}, so at any sane setting this value
     * does not bind and has no observable effect on the emitted sample. It is nevertheless <b>kept, not deprecated</b>,
     * because "inert" is not the same as "purposeless": the per-cursor draw buffers are sized to the batch, so this is
     * the ceiling on that allocation — about 0.5 MB per sampling cursor at the default — and without it a request for a
     * very large sample would allocate in proportion. Lowering it below the sample size shrinks each batch and costs
     * I/O locality only: batches are always consumed in full, so the batch size cannot influence <em>which</em> tuples
     * the sample contains. Removing the option would mean re-deriving that ceiling from something else, for no gain.
     */
    public int getSampleLeafDrawBatchSize() {
        return accessor.getInt(Option.STORAGE_SAMPLE_LEAF_DRAW_BATCH_SIZE);
    }

    public int getColumnBufferSize() {
        return accessor.getInt(Option.STORAGE_COLUMN_BUFFER_SIZE);
    }

    public long getColumnBufferPoolMaxMemory() {
        return accessor.getLong(Option.STORAGE_COLUMN_BUFFER_POOL_MAX_MEMORY);
    }

    public int getColumnBufferPoolMaxSize() {
        return accessor.getInt(Option.STORAGE_COLUMN_BUFFER_POOL_MAX_SIZE);
    }

    public long getColumnBufferAcquireTimeout() {
        return accessor.getLong(Option.STORAGE_COLUMN_BUFFER_ACQUIRE_TIMEOUT);
    }

    public int getBufferCacheNumPages() {
        return (int) (getBufferCacheSize() / (getBufferCachePageSize() + IBufferCache.RESERVED_HEADER_BYTES));
    }

    public int getMaxScheduledFlushes() {
        return accessor.getInt(Option.STORAGE_MEMORYCOMPONENT_MAX_SCHEDULED_FLUSHES);
    }

    public long getJobExecutionMemoryBudget(INcApplicationContext runtimeContext) {
        long jobExecutionMemory = MAX_HEAP_BYTES - getBufferCacheSize() - getMemoryComponentGlobalBudget();
        if (runtimeContext.isCloudDeployment()) {
            int numPartitions = runtimeContext.getIoManager().getIODevices().size();
            int maxConcurrentMerges = getMaxConcurrentMerges(numPartitions);
            int maxConcurrentFlushes = getMaxConcurrentFlushes(numPartitions);
            int writeBufferSize = runtimeContext.getCloudProperties().getWriteBufferSize();

            long columnBufferPoolMaxMemory = getColumnBufferPoolMaxMemory();
            jobExecutionMemory -= columnBufferPoolMaxMemory;
            jobExecutionMemory -= (long) (maxConcurrentFlushes + maxConcurrentMerges) * writeBufferSize;

        }
        ensureJobExecutionMemory(jobExecutionMemory, runtimeContext);
        return jobExecutionMemory;
    }

    public String getCompressionScheme() {
        return accessor.getString(Option.STORAGE_COMPRESSION_BLOCK);
    }

    public String getIoScheduler() {
        return accessor.getString(Option.STORAGE_IO_SCHEDULER);
    }

    public int getMaxConcurrentFlushes(int numPartitions) {
        int value = accessor.getInt(Option.STORAGE_MAX_CONCURRENT_FLUSHES_PER_PARTITION);
        return value != 0 ? value * numPartitions : Integer.MAX_VALUE;
    }

    /**
     * @param flushWriteBufferBytes
     *            the heap each running flush holds in write buffers, beyond what it flushes, or 0 if none
     * @return the number of flushes that may run at once while a flush drain is open: at least
     *         {@link #getMaxConcurrentFlushes(int)}, and otherwise no more than have write buffers fitting in
     *         {@link #DRAIN_FLUSH_HEAP_FRACTION} of the heap, as those are not part of any memory budget
     */
    public int getMaxConcurrentDrainFlushes(int numPartitions, long flushWriteBufferBytes) {
        int maxConcurrentFlushes = getMaxConcurrentFlushes(numPartitions);
        long drainFlushes =
                (long) accessor.getInt(Option.STORAGE_MAX_CONCURRENT_DRAIN_FLUSHES_PER_PARTITION) * numPartitions;
        if (flushWriteBufferBytes > 0) {
            drainFlushes =
                    Math.min(drainFlushes, (long) (MAX_HEAP_BYTES * DRAIN_FLUSH_HEAP_FRACTION) / flushWriteBufferBytes);
        }
        return (int) Math.max(maxConcurrentFlushes, Math.min(drainFlushes, Integer.MAX_VALUE));
    }

    public int getMaxScheduledMerges(int numPartitions) {
        int value = accessor.getInt(Option.STORAGE_MAX_SCHEDULED_MERGES_PER_PARTITION);
        return value != 0 ? value * numPartitions : Integer.MAX_VALUE;
    }

    public int getMaxConcurrentMerges(int numPartitions) {
        int value = accessor.getInt(Option.STORAGE_MAX_CONCURRENT_MERGES_PER_PARTITION);
        return value != 0 ? value * numPartitions : Integer.MAX_VALUE;
    }

    public boolean isStorageGlobalCleanup() {
        return accessor.getBoolean(Option.STORAGE_GLOBAL_CLEANUP);
    }

    public int getStorageGlobalCleanupTimeout() {
        return accessor.getInt(Option.STORAGE_GLOBAL_CLEANUP_TIMEOUT);
    }

    protected int getMetadataDatasets() {
        return MetadataIndexImmutableProperties.METADATA_DATASETS_COUNT;
    }

    protected int geSystemReservedDatasets() {
        return SYSTEM_RESERVED_DATASETS;
    }

    public long getWriteRateLimit() {
        return accessor.getLong(Option.STORAGE_WRITE_RATE_LIMIT);
    }

    public int getDiskForcePages() {
        return (int) (accessor.getLong(Option.STORAGE_DISK_FORCE_BYTES) / getBufferCachePageSize());
    }

    public int getColumnMaxTupleCount() {
        return accessor.getInt(Option.STORAGE_COLUMN_MAX_TUPLE_COUNT);
    }

    public double getColumnFreeSpaceTolerance() {
        return accessor.getDouble(Option.STORAGE_COLUMN_FREE_SPACE_TOLERANCE);
    }

    public int getColumnMaxLeafNodeSize() {
        return accessor.getInt(Option.STORAGE_COLUMN_MAX_LEAF_NODE_SIZE);
    }

    public String getStorageFormat() {
        return accessor.getString(Option.STORAGE_FORMAT);
    }

    public PartitioningScheme getPartitioningScheme() {
        return PartitioningScheme.fromName(accessor.getString(Option.STORAGE_PARTITIONING));
    }

    public int getStoragePartitionsCount() {
        return accessor.getInt(Option.STORAGE_PARTITIONS_COUNT);
    }

    public long getStorageMaxComponentSize() {
        return accessor.getLong(Option.STORAGE_MAX_COMPONENT_SIZE);
    }

    private void ensureJobExecutionMemory(long jobExecutionMemory, INcApplicationContext runtimeContext) {
        if (jobExecutionMemory <= 0) {
            String msg;
            if (runtimeContext.isCloudDeployment()) {
                msg = String.format(
                        "Invalid node memory configuration, more memory budgeted than available in JVM. Runtime max memory:"
                                + " (%d), Buffer cache memory (%d), memory component global budget (%d), cloud write buffer size (%d)",
                        MAX_HEAP_BYTES, getBufferCacheSize(), getMemoryComponentGlobalBudget(),
                        runtimeContext.getCloudProperties().getWriteBufferSize());
            } else {
                msg = String.format(
                        "Invalid node memory configuration, more memory budgeted than available in JVM. Runtime max memory:"
                                + " (%d), Buffer cache memory (%d), memory component global budget (%d)",
                        MAX_HEAP_BYTES, getBufferCacheSize(), getMemoryComponentGlobalBudget());
            }
            throw new IllegalStateException(msg);
        }
    }
}
