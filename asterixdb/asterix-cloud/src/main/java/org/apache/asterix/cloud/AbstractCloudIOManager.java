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
package org.apache.asterix.cloud;

import static org.apache.asterix.common.utils.StorageConstants.APPLICATION_ROOT_DIR_NAME;
import static org.apache.asterix.common.utils.StorageConstants.METADATA_PARTITION;
import static org.apache.asterix.common.utils.StorageConstants.METADATA_TXN_NOWAL_DIR_NAME;
import static org.apache.asterix.common.utils.StorageConstants.PARTITION_DIR_PREFIX;
import static org.apache.asterix.common.utils.StorageConstants.STORAGE_ROOT_DIR_NAME;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.FileStore;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

import org.apache.asterix.cloud.bulk.DeleteBulkCloudOperation;
import org.apache.asterix.cloud.bulk.NoOpDeleteBulkCallBack;
import org.apache.asterix.cloud.clients.CloudClientProvider;
import org.apache.asterix.cloud.clients.CloudFile;
import org.apache.asterix.cloud.clients.ICloudClient;
import org.apache.asterix.cloud.clients.ICloudGuardian;
import org.apache.asterix.cloud.clients.ICloudWriter;
import org.apache.asterix.cloud.clients.IParallelDownloader;
import org.apache.asterix.cloud.util.CloudFileUtil;
import org.apache.asterix.common.api.INamespacePathResolver;
import org.apache.asterix.common.cloud.IPartitionBootstrapper;
import org.apache.asterix.common.config.CloudProperties;
import org.apache.asterix.common.metadata.MetadataConstants;
import org.apache.asterix.common.transactions.IRecoveryManager.SystemState;
import org.apache.asterix.common.utils.Partitions;
import org.apache.asterix.common.utils.StoragePathUtil;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IFileHandle;
import org.apache.hyracks.api.io.IIOBulkOperation;
import org.apache.hyracks.api.io.IIOManager;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.api.util.IoUtil;
import org.apache.hyracks.cloud.filesystem.PhysicalDrive;
import org.apache.hyracks.cloud.io.ICloudIOManager;
import org.apache.hyracks.cloud.io.ICloudProperties;
import org.apache.hyracks.cloud.io.request.ICloudBeforeRetryRequest;
import org.apache.hyracks.cloud.io.request.ICloudRequest;
import org.apache.hyracks.cloud.io.stream.CloudInputStream;
import org.apache.hyracks.cloud.util.CloudRetryableRequestUtil;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

public abstract class AbstractCloudIOManager extends IOManager implements IPartitionBootstrapper, ICloudIOManager {
    private static final Logger LOGGER = LogManager.getLogger();
    private static final byte[] EMPTY_FILE_BYTES = "empty".getBytes();
    private static final Predicate<String> NO_OP_LIST_FILES_FILTER = (path) -> true;

    protected final ICloudClient cloudClient;
    protected final ICloudGuardian guardian;
    protected final IWriteBufferProvider writeBufferProvider;
    protected final String bucket;
    protected final Partitions partitions;
    protected final List<FileReference> partitionPaths;
    protected final IOManager localIoManager;
    protected final INamespacePathResolver nsPathResolver;
    private final List<FileStore> drivePaths;

    public AbstractCloudIOManager(IOManager ioManager, CloudProperties cloudProperties,
            INamespacePathResolver nsPathResolver, ICloudGuardian guardian) throws HyracksDataException {
        super(ioManager.getIODevices(), ioManager.getDeviceComputer(), ioManager.getIOParallelism(),
                ioManager.getQueueSize());
        this.nsPathResolver = nsPathResolver;
        this.bucket = cloudProperties.getStorageBucket();
        cloudClient = CloudClientProvider.getClient(cloudProperties, guardian);
        this.guardian = guardian;
        int numOfThreads = getIODevices().size() * getIOParallelism();
        writeBufferProvider = new WriteBufferProvider(numOfThreads, cloudClient.getWriteBufferSize());
        partitions = new Partitions();
        partitionPaths = new ArrayList<>();
        this.localIoManager = ioManager;
        drivePaths = PhysicalDrive.getDrivePaths(ioDevices);
    }

    /*
     * ******************************************************************
     * IPartitionBootstrapper functions
     * ******************************************************************
     */

    @Override
    public SystemState getSystemStateOnMissingCheckpoint() throws HyracksDataException {
        Set<CloudFile> existingMetadataFiles = getCloudMetadataPartitionFiles();
        CloudFile bootstrapMarkerPath = CloudFile.of(StoragePathUtil.getBootstrapMarkerRelativePath(nsPathResolver));
        if (existingMetadataFiles.isEmpty() || existingMetadataFiles.contains(bootstrapMarkerPath)) {
            LOGGER.info("First time to initialize this cluster: systemState = PERMANENT_DATA_LOSS");
            return SystemState.PERMANENT_DATA_LOSS;
        } else {
            LOGGER.info(
                    "Resuming a previously initialized cluster; setting system state to {} to force local recovery if needed",
                    SystemState.CORRUPTED);
            return SystemState.CORRUPTED;
        }
    }

    @Override
    public final void bootstrap(Partitions activePartitions, List<FileReference> currentOnDiskPartitions,
            boolean metadataNode, int metadataPartition, boolean ensureCompleteBootstrap) throws HyracksDataException {
        partitions.clear();
        partitions.addAll(activePartitions);
        if (metadataNode) {
            partitions.add(metadataPartition);
            if (ensureCompleteBootstrap) {
                ensureCompleteMetadataBootstrap();
            }
        }

        partitionPaths.clear();
        for (Integer partition : activePartitions) {
            String partitionDir = PARTITION_DIR_PREFIX + partition;
            partitionPaths.add(resolve(STORAGE_ROOT_DIR_NAME + File.separator + partitionDir));
        }

        LOGGER.info("Initializing cloud manager with ({}) storage partitions: {}", partitions.size(), partitions);
        if (!currentOnDiskPartitions.isEmpty()) {
            deleteUnkeptPartitionDirs(currentOnDiskPartitions);
            cleanupLocalFiles();
        }
        if (partitions.contains(metadataPartition)) {
            // A metadata transaction log is deleted from the cloud before locally, so a log left only locally is of a
            // settled statement, which rolling back would undo. The log dir is outside the partitions cleaned above,
            // so it is cleaned here, before the rollback lists it through whichever caching policy is in use
            CloudFileUtil.deleteLocalOnlyFiles(localIoManager, cloudClient, bucket, localIoManager
                    .resolve(METADATA_TXN_NOWAL_DIR_NAME + File.separator + PARTITION_DIR_PREFIX + METADATA_PARTITION));
        }

        // Has different implementations depending on the caching policy
        downloadPartitions(metadataNode, metadataPartition);
        downloadAllLibraries();
    }

    private void deleteUnkeptPartitionDirs(List<FileReference> currentOnDiskPartitions) throws HyracksDataException {
        for (FileReference partitionDir : currentOnDiskPartitions) {
            int partitionNum = StoragePathUtil.getPartitionNumFromRelativePath(partitionDir.getRelativePath());
            if (!partitions.contains(partitionNum)) {
                LOGGER.warn("Deleting storage partition {} as it does not belong to the current storage partitions {}",
                        partitionNum, partitions);
                localIoManager.delete(partitionDir);
            }
        }
    }

    private void cleanupLocalFiles() throws HyracksDataException {
        // a listing is safe to repeat, and nothing above this bootstrap step retries it
        Set<CloudFile> cloudFiles = CloudRetryableRequestUtil
                .run(() -> cloudClient.listObjects(bucket, STORAGE_ROOT_DIR_NAME, IoUtil.NO_OP_FILTER));
        LOGGER.debug("+cleanupLocalFiles: cloud files: {}", cloudFiles);
        if (cloudFiles.isEmpty()) {
            LOGGER.warn("No files in the cloud. Deleting all local files in partitions {}...", partitions);
            for (FileReference partitionPath : partitionPaths) {
                if (localIoManager.exists(partitionPath)) {
                    // Clean local dir from all files
                    localIoManager.cleanDirectory(partitionPath);
                }
            }
        } else {
            LOGGER.info("Cleaning node partitions {}...", partitions);
            for (FileReference partitionPath : partitionPaths) {
                CloudFileUtil.cleanDirectoryFiles(localIoManager, cloudFiles, partitionPath);
            }
        }
    }

    protected abstract void downloadPartitions(boolean metadataNode, int metadataPartition) throws HyracksDataException;

    protected abstract Set<UncachedFileReference> getUncachedFiles();

    /**
     * Files of this node's partitions that are in cloud storage but have not yet been brought to the local drive. A
     * file leaves this set when its index is first opened, although with holes allowed its pages may still be read from
     * the cloud afterwards, and it can return to it when the index is evicted. Does not wait for a download in
     * progress, so suits being polled for metrics.
     *
     * @return number of uncached files
     */
    public abstract int getUncachedFileCount();

    /**
     * @return total size of the files counted by {@link #getUncachedFileCount()}, in bytes
     */
    public abstract long getUncachedFileBytes();

    @Override
    public void downloadLibrary(Collection<FileReference> libPath) throws HyracksDataException {
        try (IParallelDownloader downloader = cloudClient.createParallelDownloader(bucket, localIoManager)) {
            LOGGER.info("Downloading all files located in {}", libPath);
            downloader.downloadDirectoriesWithRetry(libPath);
            LOGGER.info("Finished downloading {}", libPath);
        }
    }

    public void downloadAllLibraries() throws HyracksDataException {
        try (IParallelDownloader downloader = cloudClient.createParallelDownloader(bucket, localIoManager)) {
            FileReference appDir = resolveAbsolutePath(
                    localIoManager.getWorkspacePath(0).getPath() + File.separator + APPLICATION_ROOT_DIR_NAME);
            LOGGER.info("Downloading all libraries in + {}", appDir);
            downloader.downloadDirectoriesWithRetry(Collections.singletonList(appDir));
            LOGGER.info("Finished downloading all libraries");
        }
    }

    /*
     * ******************************************************************
     * ICloudIOManager functions
     * ******************************************************************
     */

    @Override
    public final void cloudRead(IFileHandle fHandle, long offset, ByteBuffer data) throws HyracksDataException {
        int position = data.position();
        ICloudRequest request =
                () -> cloudClient.read(bucket, fHandle.getFileReference().getRelativePath(), offset, data);
        ICloudBeforeRetryRequest retry = () -> data.position(position);
        // the retry for this read request: resetting the position rereads the same range into the same place
        CloudRetryableRequestUtil.run(request, retry);
    }

    @Override
    public final CloudInputStream cloudRead(IFileHandle fHandle, long offset, long length) throws HyracksDataException {
        // opening the stream is one request, safe to repeat; the reads on it are retried where they are made
        return CloudRetryableRequestUtil.run(() -> new CloudInputStream(this, fHandle,
                cloudClient.getObjectStream(bucket, fHandle.getFileReference().getRelativePath(), offset, length),
                offset, length));
    }

    @Override
    public void restoreStream(CloudInputStream cloudStream) {
        LOGGER.warn("Restoring stream from cloud, {}", cloudStream);
        /*
         * This cloud request should not be called using CloudRetryableRequestUtil as it is the responsibility of the
         * caller to warp this request as ICloudRequest or ICloudRetry.
         */
        InputStream stream = cloudClient.getObjectStream(bucket, cloudStream.getPath(), cloudStream.getOffset(),
                cloudStream.getRemaining());
        cloudStream.setInputStream(stream);
    }

    @Override
    public final int localWriter(IFileHandle fHandle, long offset, ByteBuffer data) throws HyracksDataException {
        // Using syncWrite here to avoid closing the file channel when the thread is interrupted
        return localIoManager.syncWrite(fHandle, offset, data);
    }

    @Override
    public final long localWriter(IFileHandle fHandle, long offset, ByteBuffer[] data) throws HyracksDataException {
        // Using syncWrite here to avoid closing the file channel when the thread is interrupted
        return localIoManager.syncWrite(fHandle, offset, data);
    }

    /** The local-only write for callers that see this manager only as an {@code IOManager}. */
    @Override
    public final int localWriteOnly(IFileHandle fHandle, long offset, ByteBuffer data) throws HyracksDataException {
        return localWriter(fHandle, offset, data);
    }

    @Override
    public final long localWriteOnly(IFileHandle fHandle, long offset, ByteBuffer[] data) throws HyracksDataException {
        return localWriter(fHandle, offset, data);
    }

    @Override
    public final int cloudWrite(IFileHandle fHandle, long offset, ByteBuffer data) throws HyracksDataException {
        ICloudWriter cloudWriter = ((CloudFileHandle) fHandle).getCloudWriter();
        ((CloudFileHandle) fHandle).uploadWritten();
        int writtenBytes;
        try {
            ensurePosition(fHandle, cloudWriter.position(), offset);
            writtenBytes = cloudWriter.write(data);
        } catch (HyracksDataException e) {
            cloudWriter.abort();
            throw e;
        }
        return writtenBytes;
    }

    @Override
    public final long cloudWrite(IFileHandle fHandle, long offset, ByteBuffer[] data) throws HyracksDataException {
        ICloudWriter cloudWriter = ((CloudFileHandle) fHandle).getCloudWriter();
        ((CloudFileHandle) fHandle).uploadWritten();
        int writtenBytes;
        try {
            ensurePosition(fHandle, cloudWriter.position(), offset);
            writtenBytes = cloudWriter.write(data[0], data[1]);
        } catch (HyracksDataException e) {
            cloudWriter.abort();
            throw e;
        }
        return writtenBytes;
    }

    /*
     * ******************************************************************
     * IIOManager functions
     * ******************************************************************
     */

    @Override
    public final IFileHandle open(FileReference fileRef, FileReadWriteMode rwMode, FileSyncMode syncMode)
            throws HyracksDataException {
        ICloudWriter cloudWriter = cloudClient.createWriter(bucket, fileRef.getRelativePath(), writeBufferProvider);
        CloudFileHandle fHandle = new CloudFileHandle(fileRef, cloudWriter);
        onOpen(fHandle);
        try {
            fHandle.open(rwMode, syncMode);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
        return fHandle;
    }

    /**
     * Action required to do when opening a file
     *
     * @param fileHandle file to open
     */
    protected abstract void onOpen(CloudFileHandle fileHandle) throws HyracksDataException;

    @Override
    public final long doSyncWrite(IFileHandle fHandle, long offset, ByteBuffer[] dataArray)
            throws HyracksDataException {
        // Save original position and limit
        ByteBuffer buffer1 = dataArray[0];
        int position1 = buffer1.position();

        ByteBuffer buffer2 = dataArray[1];
        int position2 = buffer2.position();

        long writtenBytes = localIoManager.doSyncWrite(fHandle, offset, dataArray);

        // Restore original position
        buffer1.position(position1);
        buffer2.position(position2);

        cloudWrite(fHandle, offset, dataArray);
        return writtenBytes;
    }

    @Override
    public final int doSyncWrite(IFileHandle fHandle, long offset, ByteBuffer data) throws HyracksDataException {
        // Save original position and limit
        int position = data.position();

        int writtenBytes = localIoManager.doSyncWrite(fHandle, offset, data);

        // Restore original position
        data.position(position);
        cloudWrite(fHandle, offset, data);
        return writtenBytes;
    }

    @Override
    public IIOBulkOperation createDeleteBulkOperation() {
        return new DeleteBulkCloudOperation(localIoManager, bucket, cloudClient, NoOpDeleteBulkCallBack.INSTANCE);
    }

    /**
     * Restores the file first if it was evicted from the local cache while its descriptor was released, as opening it
     * would.
     */
    @Override
    public final void reopen(IFileHandle fHandle) throws HyracksDataException {
        onOpen((CloudFileHandle) fHandle);
        super.reopen(fHandle);
    }

    @Override
    public final void close(IFileHandle fHandle) throws HyracksDataException {
        try {
            CloudFileHandle cloudFileHandle = (CloudFileHandle) fHandle;
            cloudFileHandle.close();
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    @Override
    public final void sync(IFileHandle fileHandle, boolean metadata) throws HyracksDataException {
        HyracksDataException savedEx = null;
        if (metadata) {
            // only finish writing if metadata == true to prevent write limiter from finishing the stream and
            // completing the upload.
            ICloudWriter cloudWriter = ((CloudFileHandle) fileHandle).getCloudWriter();
            try {
                ensureLocalCopyReachesCloudCopy(localIoManager, fileHandle, cloudWriter.position());
                cloudWriter.finish();
                ((CloudFileHandle) fileHandle).uploadFinished();
            } catch (HyracksDataException e) {
                savedEx = e;
            }

            if (savedEx != null) {
                try {
                    cloudWriter.abort();
                } catch (HyracksDataException e) {
                    savedEx.addSuppressed(e);
                }
                throw savedEx;
            }
        }
        // Sync only after finalizing the upload to cloud storage
        localIoManager.sync(fileHandle, metadata);
    }

    /**
     * Fails the upload of a file that allows holes when its local copy ends before its cloud copy. Pages written to
     * cloud storage only are holes in the local file, recognised as holes only where a locally written page follows:
     * a page past the local end of the file reads back as nothing, and the reader takes whatever its buffer held.
     *
     * @param cloudLength the number of bytes written to the file's cloud copy
     */
    static void ensureLocalCopyReachesCloudCopy(IOManager localIoManager, IFileHandle fileHandle, long cloudLength)
            throws HyracksDataException {
        FileReference file = fileHandle.getFileReference();
        if (!file.areHolesAllowed()) {
            return;
        }
        // the local IOManager's size is the local file's, where this one may answer with the cloud copy's
        long localLength = localIoManager.getSize(fileHandle);
        if (localLength < cloudLength) {
            throw HyracksDataException.create(new IllegalStateException("the local copy of " + file + " ends at "
                    + localLength + " bytes, before its cloud copy, which ends at " + cloudLength));
        }
    }

    /**
     * An object appears in cloud storage only when its upload is finished, so one that exists is complete.
     */
    @Override
    public final boolean isPersisted(FileReference fileRef) throws HyracksDataException {
        // an existence check is safe to repeat, and the cloud client adds no retry of its own
        return CloudRetryableRequestUtil.run(() -> cloudClient.exists(bucket, fileRef.getRelativePath()));
    }

    @Override
    public final void create(FileReference fileRef) throws HyracksDataException {
        // We need to delete the local file on create as the cloud storage didn't complete the upload
        // In other words, both cloud files and the local files are not in sync
        overwrite(fileRef, EMPTY_FILE_BYTES);
        localIoManager.delete(fileRef);
        localIoManager.create(fileRef);
    }

    @Override
    public final void copyDirectory(FileReference srcFileRef, FileReference destFileRef) throws HyracksDataException {
        // copying onto the same destination again overwrites it, so the copy is safe to repeat
        CloudRetryableRequestUtil.run(() -> cloudClient.copy(bucket, srcFileRef.getRelativePath(), destFileRef));
        localIoManager.copyDirectory(srcFileRef, destFileRef);
    }

    // TODO(htowaileb): the localIoManager is closed by the node controller service as well, check if we need this
    @Override
    public final void close() throws IOException {
        cloudClient.close();
        super.close();
        localIoManager.close();
    }

    /**
     * Returns a list of all stored objects (sorted ASC by path) in the cloud and their sizes. The already cached files
     * are retrieved by listing the local disk, while the uncached files are retrieved from uncached files trackers.
     *
     * @param objectMapper to create the result {@link JsonNode}
     * @return {@link JsonNode} with stored objects' information
     */
    public final JsonNode listAsJson(ObjectMapper objectMapper) {
        ArrayNode objectsInfo = objectMapper.createArrayNode();
        try {
            List<CloudFile> allFiles = list();
            allFiles.sort((x, y) -> String.CASE_INSENSITIVE_ORDER.compare(x.getPath(), y.getPath()));
            for (CloudFile file : allFiles) {
                ObjectNode objectInfo = objectsInfo.addObject();
                objectInfo.put("path", file.getPath());
                objectInfo.put("size", file.getSize());
            }
            return objectsInfo;
        } catch (Throwable th) {
            LOGGER.warn("Failed to retrieve list of all cloud files", th);
            objectsInfo.removeAll();
            ObjectNode objectInfo = objectsInfo.addObject();
            objectInfo.put("error", "Failed to retrieve list of all cloud files. " + th.getMessage());
            return objectsInfo;
        }
    }

    private List<CloudFile> list() {
        List<CloudFile> allFiles = new ArrayList<>();
        // get cached files (read from disk)
        for (IODeviceHandle deviceHandle : getIODevices()) {
            FileReference storageRoot = deviceHandle.createFileRef(STORAGE_ROOT_DIR_NAME);

            Set<FileReference> deviceFiles;
            try {
                deviceFiles = localIoManager.list(storageRoot, IoUtil.NO_OP_FILTER);
            } catch (Throwable th) {
                LOGGER.warn("Failed to get local storage files for root {}", storageRoot.getRelativePath(), th);
                continue;
            }

            for (FileReference fileReference : deviceFiles) {
                try {
                    allFiles.add(CloudFile.of(fileReference.getRelativePath(), fileReference.getFile().length()));
                } catch (Throwable th) {
                    LOGGER.warn("Encountered issue for local storage file {}", fileReference.getRelativePath(), th);
                }
            }
        }

        // get uncached files from uncached files tracker
        for (UncachedFileReference uncachedFile : getUncachedFiles()) {
            allFiles.add(CloudFile.of(uncachedFile.getRelativePath(), uncachedFile.getSize()));
        }
        return allFiles;
    }

    /**
     * Writes the bytes to the specified key in the bucket
     *
     * @param key   the key where the bytes will be written
     * @param bytes the bytes to write
     */
    public final void put(String key, byte[] bytes) throws HyracksDataException {
        // a write overwrites the object, so it is safe to repeat, and the cloud client adds no retry of its own
        CloudRetryableRequestUtil.run(() -> cloudClient.write(bucket, key, bytes));
    }

    public ICloudClient getCloudClient() {
        return cloudClient;
    }

    private Set<CloudFile> getCloudMetadataPartitionFiles() throws HyracksDataException {
        String metadataNamespacePath = StoragePathUtil.getNamespacePath(nsPathResolver,
                MetadataConstants.METADATA_NAMESPACE, METADATA_PARTITION);
        // a listing is safe to repeat, and nothing above this bootstrap step retries it
        return CloudRetryableRequestUtil
                .run(() -> cloudClient.listObjects(bucket, metadataNamespacePath, IoUtil.NO_OP_FILTER));
    }

    private void ensureCompleteMetadataBootstrap() throws HyracksDataException {
        Set<CloudFile> metadataPartitionFiles = getCloudMetadataPartitionFiles();
        CloudFile marker = CloudFile.of(StoragePathUtil.getBootstrapMarkerRelativePath(nsPathResolver));
        boolean foundBootstrapMarker = metadataPartitionFiles.contains(marker);
        // if the bootstrap file exists, we failed to bootstrap --> delete all partial files in metadata partition
        if (foundBootstrapMarker) {
            LOGGER.info(
                    "detected failed bootstrap attempted, deleting all existing files in the metadata partition: {}",
                    metadataPartitionFiles);
            IIOBulkOperation deleteBulkOperation = createDeleteBulkOperation();
            for (CloudFile file : metadataPartitionFiles) {
                deleteBulkOperation.add(resolve(file.getPath()));
            }
            performBulkOperation(deleteBulkOperation);
        }
    }

    private void ensurePosition(IFileHandle fileHandle, long cloudOffset, long requestedWriteOffset) {
        if (cloudOffset != requestedWriteOffset) {
            throw new IllegalStateException("Misaligned positions in " + fileHandle.getFileReference()
                    + ", cloudOffset: " + cloudOffset + " != requestedWriteOffset: " + requestedWriteOffset);
        }
    }

    public long getTotalRemoteStorageSizeForNodeBytes() {
        return getSize(NO_OP_LIST_FILES_FILTER);
    }

    @Override
    public long getSize(Predicate<String> relativePathFilter) {
        long totalSize = localIoManager.getSize(relativePathFilter);

        // get uncached files from uncached files tracker
        for (UncachedFileReference uncachedFile : getUncachedFiles()) {
            if (relativePathFilter.test(uncachedFile.getRelativePath())) {
                totalSize += uncachedFile.getSize();
            }
        }
        return totalSize;
    }

    @Override
    public long getTotalDiskUsage() {
        return PhysicalDrive.getUsedSpace(drivePaths);
    }

    @Override
    public IIOManager getLocalIOManager() {
        return localIoManager;
    }

    @Override
    public void reloadConfiguration(ICloudProperties newProperties) throws HyracksDataException {
        cloudClient.reloadConfiguration(newProperties);
    }
}
