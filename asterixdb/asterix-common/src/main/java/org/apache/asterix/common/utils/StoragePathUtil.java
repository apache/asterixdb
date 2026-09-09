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
package org.apache.asterix.common.utils;

import static org.apache.asterix.common.utils.StorageConstants.METADATA_PARTITION;
import static org.apache.asterix.common.utils.StorageConstants.PARTITION_DIR_PREFIX;
import static org.apache.asterix.common.utils.StorageConstants.STORAGE_ROOT_DIR_NAME;

import java.io.File;
import java.nio.file.Paths;
import java.util.Iterator;
import java.util.List;

import org.apache.asterix.common.api.INamespacePathResolver;
import org.apache.asterix.common.cluster.ClusterPartition;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.common.metadata.MetadataConstants;
import org.apache.asterix.common.metadata.Namespace;
import org.apache.asterix.common.storage.ResourceReference;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hyracks.algebricks.common.constraints.AlgebricksAbsolutePartitionConstraint;
import org.apache.hyracks.algebricks.common.constraints.AlgebricksPartitionConstraint;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.DefaultIoDeviceFileSplit;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.FileSplit;
import org.apache.hyracks.api.io.IIOManager;
import org.apache.hyracks.api.io.MappedFileSplit;
import org.apache.hyracks.dataflow.std.file.ConstantFileSplitProvider;
import org.apache.hyracks.dataflow.std.file.IFileSplitProvider;
import org.apache.hyracks.util.file.FileUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class StoragePathUtil {

    private static final Logger LOGGER = LogManager.getLogger();
    public static final char DATAVERSE_CONTINUATION_MARKER = '^';
    private static final String PARTITION_PATH = STORAGE_ROOT_DIR_NAME + File.separator + PARTITION_DIR_PREFIX;

    private StoragePathUtil() {
    }

    public static IFileSplitProvider splitProvider(FileSplit[] splits) {
        return new ConstantFileSplitProvider(splits);
    }

    public static Pair<IFileSplitProvider, AlgebricksPartitionConstraint> splitProviderAndPartitionConstraints(
            FileSplit[] splits) {
        IFileSplitProvider splitProvider = splitProvider(splits);
        String[] loc = new String[splits.length];
        for (int p = 0; p < splits.length; p++) {
            loc[p] = splits[p].getNodeName();
        }
        AlgebricksPartitionConstraint pc = new AlgebricksAbsolutePartitionConstraint(loc);
        return Pair.of(splitProvider, pc);
    }

    public static FileSplit getFileSplitForClusterPartition(ClusterPartition partition, String relativePath) {
        return new MappedFileSplit(partition.getActiveNodeId(), relativePath, partition.getIODeviceNum());
    }

    public static FileSplit getDefaultIoDeviceFileSpiltForNode(String nodeId, String relativePath) {
        return new DefaultIoDeviceFileSplit(nodeId, relativePath);
    }

    public static String prepareStoragePartitionPath(int partitionId) {
        return Paths.get(StorageConstants.STORAGE_ROOT_DIR_NAME, PARTITION_DIR_PREFIX + partitionId).toString();
    }

    public static String prepareIngestionLogPath() {
        return Paths.get(StorageConstants.INGESTION_LOGS_DIR_NAME).toString();
    }

    public static String prepareNamespaceIndexName(String datasetName, String idxName, long rebalanceCount,
            String namespacePath) {
        return prepareNamespaceComponentName(namespacePath, prepareFullIndexName(datasetName, idxName, rebalanceCount));
    }

    public static String prepareDataverseName(DataverseName dataverseName) {
        List<String> parts = dataverseName.getParts();
        if (parts.size() < 2) {
            return parts.get(0);
        }
        Iterator<String> dvParts = parts.iterator();
        StringBuilder builder = new StringBuilder();
        builder.append(dvParts.next());
        while (dvParts.hasNext()) {
            builder.append(File.separatorChar).append(DATAVERSE_CONTINUATION_MARKER).append(dvParts.next());
        }
        return builder.toString();
    }

    public static String prepareNamespaceComponentName(String namespacePath, String component) {
        return namespacePath + File.separatorChar + component;
    }

    private static String prepareFullIndexName(String datasetName, String idxName, long rebalanceCount) {
        return datasetName + File.separator + rebalanceCount + File.separator + idxName;
    }

    /**
     * Reads the partition number out of a <em>device-relative</em> storage path, i.e. one that begins at the
     * {@code storage} root, as {@link #prepareStoragePartitionPath} writes it.
     * <p>
     * The partition directory is identified by its position -- the first path component below the storage
     * root -- and not by searching the string for {@code partition_}. Searching cannot work at either end: a
     * dataverse or collection may legitimately be named {@code partition_9}, and an IO device may be mounted
     * under a directory containing {@code partition_}. Anchoring at the front also means an absolute path is
     * rejected outright rather than quietly parsed, which is the contract this method's name has always
     * claimed.
     * <p>
     * The number may be negative: the metadata partition lives at {@code storage/partition_-1}, per
     * {@link StorageConstants#METADATA_PARTITION}.
     *
     * @return the partition number, or {@link StorageConstants#INVALID_PARTITION_ID} if the path does not
     *         begin with a partition directory. Callers that act destructively on the result must reject
     *         that value explicitly; it is no partition anyone owns, so "not one of mine" is never a safe
     *         reading of it. Callers that need a partition use {@link #requirePartitionNum} instead.
     */
    public static int getPartitionNumFromRelativePath(String relativePath) {
        int idx = STORAGE_ROOT_DIR_NAME.length();
        if (!relativePath.startsWith(STORAGE_ROOT_DIR_NAME) || idx >= relativePath.length()
                || !isSeparator(relativePath.charAt(idx))) {
            return StorageConstants.INVALID_PARTITION_ID;
        }
        idx++;
        if (!relativePath.startsWith(PARTITION_DIR_PREFIX, idx)) {
            return StorageConstants.INVALID_PARTITION_ID;
        }
        idx += PARTITION_DIR_PREFIX.length();
        int end = idx;
        while (end < relativePath.length() && !isSeparator(relativePath.charAt(end))) {
            end++;
        }
        try {
            return Integer.parseInt(relativePath, idx, end, 10);
        } catch (NumberFormatException e) {
            // a directory that merely starts with "partition_" is not a partition directory
            return StorageConstants.INVALID_PARTITION_ID;
        }
    }

    /**
     * Same as {@link #getPartitionNumFromRelativePath}, for callers that need the path's partition and have
     * no meaningful fallback without one, such as placing a file on a device or registering an index.
     * <p>
     * The exception is unchecked because several of these callers implement interfaces that declare none,
     * and these paths already failed with an unchecked exception from the parser before
     * {@link StorageConstants#INVALID_PARTITION_ID} existed.
     *
     * @return the partition number, never {@link StorageConstants#INVALID_PARTITION_ID}
     * @throws IllegalArgumentException if the path does not begin with a partition directory
     */
    public static int requirePartitionNum(String relativePath) {
        int partition = getPartitionNumFromRelativePath(relativePath);
        if (partition == StorageConstants.INVALID_PARTITION_ID) {
            throw new IllegalArgumentException("not a storage partition path: " + relativePath);
        }
        return partition;
    }

    private static boolean isSeparator(char c) {
        // cloud object keys always use '/', on-disk paths use the platform separator
        return c == '/' || c == File.separatorChar;
    }

    /**
     * @param fileAbsolutePath
     * @return the file's index relative path starting from the storage directory
     */
    public static String getIndexFileRelativePath(String fileAbsolutePath) {
        return ResourceReference.of(fileAbsolutePath).getRelativePath().toString();
    }

    /**
     * @param fileAbsolutePath
     * @return the file's relative path starting from the storage directory
     */
    public static String getFileRelativePath(String fileAbsolutePath) {
        return ResourceReference.of(fileAbsolutePath).getFileRelativePath().toString();
    }

    public static FileReference getIndexRootPath(IIOManager ioManager, String relativePath)
            throws HyracksDataException {
        int separatorIndex = relativePath.lastIndexOf(File.separatorChar);
        String parentDirectory = relativePath.substring(0, separatorIndex);
        return ioManager.resolve(parentDirectory);
    }

    /**
     * Create a file
     * Note: this method is not thread safe. It is the responsibility of the caller to ensure no path conflict when
     * creating files simultaneously
     *
     * @param name
     * @param count
     * @return
     * @throws HyracksDataException
     */
    public static File createFile(String name, int count) throws HyracksDataException {
        try {
            String fileName = name + "_" + count;
            File file = new File(fileName);
            if (file.getParentFile() != null) {
                file.getParentFile().mkdirs();
            }
            if (!file.exists()) {
                boolean success = file.createNewFile();
                if (!success) {
                    throw new HyracksDataException("Unable to create spill file " + fileName);
                } else {
                    if (LOGGER.isInfoEnabled()) {
                        LOGGER.info("Created spill file " + file.getAbsolutePath());
                    }
                }
            } else {
                throw new HyracksDataException("spill file " + fileName + " already exists");
            }
            return file;
        } catch (Exception e) {
            throw HyracksDataException.create(e);
        }
    }

    /**
     * Gets the index name part in the index relative path.
     *
     * @param path
     * @return The index name
     */
    public static String getIndexNameFromPath(String path) {
        return Paths.get(path).getFileName().toString();
    }

    /**
     * Get the path of the index containing the passed reference
     *
     * @param ioManager
     * @param ref
     * @return
     * @throws HyracksDataException
     */
    public static FileReference getIndexPath(IIOManager ioManager, ResourceReference ref) throws HyracksDataException {
        return ioManager.resolve(ref.getRelativePath().toString());
    }

    /**
     * Returns the index's path after the partition directory
     * Example:
     * - Input:
     * /../storage/partition_8/dataverse_p1[/^dataverse_p2[/^dataverse_p3...]]/dataset/rebalanceCount/index/0_0_b
     * - Output
     * dataverse_p1[/^dataverse_p2[/^dataverse_p3...]]/dataset/rebalanceCount/index
     *
     * @param fileReference a file inside the index director
     * @param isDirectory   if the provided {@link FileReference} corresponds to a directory
     * @return index path
     */
    public static String getIndexSubPath(FileReference fileReference, boolean isDirectory) {
        String relativePath = fileReference.getRelativePath();
        if (relativePath.length() <= PARTITION_PATH.length() || !relativePath.startsWith(PARTITION_PATH)) {
            return "";
        }
        String partition = PARTITION_PATH + requirePartitionNum(relativePath);
        int partitionStart = relativePath.indexOf(partition);
        int start = partitionStart + partition.length() + 1;
        int end = isDirectory ? relativePath.length() : relativePath.lastIndexOf('/');
        if (start >= end) {
            // This could happen if the provided path contains only a partition path (e.g., storage/partition_0)
            return "";
        }
        return relativePath.substring(start, end);
    }

    public static boolean hasSameStorageRoot(FileReference file1, FileReference file2) {
        return file1.getDeviceHandle().equals(file2.getDeviceHandle());
    }

    public static boolean isRelativeParent(FileReference parent, FileReference child) {
        String childPath = child.getRelativePath();
        String parentPath = parent.getRelativePath();
        boolean isMatch = childPath.startsWith(parentPath);
        if (isMatch) {
            int parentPathLength = parentPath.length();
            if (childPath.length() == parentPathLength) {
                return true;
            }
            return childPath.charAt(parentPathLength) == File.separatorChar;
        }
        return false;
    }

    public static String getNamespacePath(INamespacePathResolver nsPathResolver, Namespace namespace, int partition) {
        return FileUtil.joinPath(prepareStoragePartitionPath(partition), nsPathResolver.resolve(namespace));
    }

    public static String getBootstrapMarkerRelativePath(INamespacePathResolver namespacePathResolver) {
        String metadataNamespacePath = StoragePathUtil.getNamespacePath(namespacePathResolver,
                MetadataConstants.METADATA_NAMESPACE, METADATA_PARTITION);
        return FileUtil.joinPath(metadataNamespacePath, StorageConstants.BOOTSTRAP_FILE_NAME);
    }
}
