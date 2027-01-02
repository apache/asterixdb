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

package org.apache.asterix.cloud.clients.azure.blobstorage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.asterix.cloud.clients.AbstractParallelDownloader;
import org.apache.asterix.cloud.clients.DownloadStaging;
import org.apache.asterix.cloud.clients.profiler.IRequestProfilerLimiter;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.util.ExceptionUtils;
import org.apache.hyracks.cloud.util.CloudRetryableRequestUtil;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.hyracks.util.ExponentialRetryPolicy;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.azure.storage.blob.BlobAsyncClient;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.ListBlobsOptions;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

public class AzureParallelDownloader extends AbstractParallelDownloader {
    private static final Logger LOGGER = LogManager.getLogger();
    private final BlobContainerAsyncClient blobContainerAsyncClient;
    private final IRequestProfilerLimiter profiler;
    private final AzBlobStorageClientConfig config;
    private final Retry retryPolicy;

    public AzureParallelDownloader(IOManager ioManager, BlobContainerAsyncClient blobContainerAsyncClient,
            IRequestProfilerLimiter profiler, AzBlobStorageClientConfig config) {
        this.blobContainerAsyncClient = blobContainerAsyncClient;
        this.profiler = profiler;
        this.config = config;
        // the shared budget and delay cap; the policy's own defaults are a separate count and leave delays uncapped
        this.retryPolicy = ReactiveExponentialRetryPolicy.retryPolicy(new ExponentialRetryPolicy(
                CloudRetryableRequestUtil.NUMBER_OF_RETRIES, CloudRetryableRequestUtil.MAX_DELAY_BETWEEN_RETRIES));
    }

    @Override
    public void downloadFiles(Collection<FileReference> toDownload) throws HyracksDataException {
        try (DownloadStaging staging = new DownloadStaging()) {
            downloadFilesAndWait(toDownload, staging);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    private void downloadFilesAndWait(Collection<FileReference> toDownload, DownloadStaging staging)
            throws IOException {
        Map<FileReference, Mono<Void>> downloads = new HashMap<>();
        int maxConcurrent = config.getRequestsMaxPendingHttpConnections();
        staging.createDirectories(toDownload);

        for (FileReference fileReference : toDownload) {
            profiler.objectGet();

            BlobAsyncClient blobAsyncClient =
                    blobContainerAsyncClient.getBlobAsyncClient(config.getPrefix() + fileReference.getRelativePath());

            // overwrite: a retry must be able to replace a partially written file from the previous attempt
            Mono<Void> downloadTask =
                    blobAsyncClient.downloadToFile(staging.getPath(fileReference).toString(), true).then();
            downloads.put(fileReference, downloadTask);

            if (maxConcurrent > 0 && downloads.size() >= maxConcurrent) {
                waitForFileDownloads(downloads, staging);
                downloads.clear();
            }
        }

        if (!downloads.isEmpty()) {
            waitForFileDownloads(downloads, staging);
        }
    }

    private void waitForFileDownloads(Map<FileReference, Mono<Void>> downloads, DownloadStaging staging)
            throws IOException {
        runBlockingWithExceptionHandling(() -> Flux.fromIterable(downloads.values())
                .flatMapDelayError(mono -> mono.retryWhen(retryPolicy), downloads.size(), downloads.size()).then()
                .block());
        for (FileReference file : downloads.keySet()) {
            staging.publish(file);
        }
    }

    @Override
    public Set<FileReference> downloadDirectories(Collection<FileReference> directories) throws IOException {
        try (DownloadStaging staging = new DownloadStaging()) {
            return downloadDirectories(directories, staging);
        }
    }

    private Set<FileReference> downloadDirectories(Collection<FileReference> directories, DownloadStaging staging)
            throws IOException {
        // both filled by the client's threads
        Set<FileReference> failedFiles = ConcurrentHashMap.newKeySet();
        Set<FileReference> downloadedFiles = ConcurrentHashMap.newKeySet();
        // resolved here, since only this thread may use the staging
        Map<FileReference, Path> stagingRoots = new HashMap<>();
        directories.forEach(directory -> stagingRoots.put(directory, staging.getRoot(directory.getDeviceHandle())));
        List<Mono<Void>> directoryDownloads = new ArrayList<>();

        for (FileReference directory : directories) {
            Mono<Void> directoryTask =
                    downloadDirectoryAsync(directory, stagingRoots.get(directory), downloadedFiles, failedFiles)
                            .onErrorResume(e -> {
                                LOGGER.info("Failed to download directory {}", directory, e);
                                return Mono.empty(); // Continue even if a directory fails
                            });
            directoryDownloads.add(directoryTask);
        }

        int concurrency = config.getRequestsMaxPendingHttpConnections();
        runBlockingWithExceptionHandling(() -> Flux.fromIterable(directoryDownloads)
                .flatMapDelayError(mono -> mono.retryWhen(retryPolicy), concurrency, concurrency).then().block());

        for (FileReference file : downloadedFiles) {
            staging.publish(file);
        }
        return failedFiles;
    }

    private Mono<Void> downloadDirectoryAsync(FileReference directory, Path stagingRoot,
            Set<FileReference> downloadedFiles, Set<FileReference> failedFiles) {
        return getBlobItems(directory).flatMap(blobItem -> {
            profiler.objectGet();
            return downloadBlobAsync(directory, stagingRoot, blobItem, downloadedFiles, failedFiles);
        }, config.getRequestsMaxPendingHttpConnections()).then().doOnError(error -> {
            LOGGER.info("Failed to download blobs under {}", getListPrefix(directory), error);
            failedFiles.add(directory); // Record directory failure
        });
    }

    private Mono<Void> downloadBlobAsync(FileReference directory, Path stagingRoot, BlobItem blobItem,
            Set<FileReference> downloadedFiles, Set<FileReference> failedFiles) {
        FileReference diskDestFile = toLocalFile(directory, blobItem.getName());
        try {
            Path stagedPath = stagingRoot.resolve(diskDestFile.getRelativePath());
            Files.createDirectories(stagedPath.getParent());

            BlobAsyncClient blobAsyncClient = blobContainerAsyncClient.getBlobAsyncClient(blobItem.getName());

            // overwrite: a retry must be able to replace a partially written file from the previous attempt
            return blobAsyncClient.downloadToFile(stagedPath.toString(), true).doOnError(error -> {
                LOGGER.info("Failed to download blob {} into {}", blobItem.getName(), diskDestFile, error);
                failedFiles.add(diskDestFile);
            }).doOnSuccess(properties -> downloadedFiles.add(diskDestFile)).then();
        } catch (Exception e) {
            LOGGER.info("Failed to prepare download of blob {} into {}", blobItem.getName(), diskDestFile, e);
            failedFiles.add(diskDestFile);
            return Mono.error(HyracksDataException.create(e));
        }
    }

    @Override
    protected String getPrefix() {
        return config.getPrefix();
    }

    private Flux<BlobItem> getBlobItems(FileReference directoryToDownload) {
        ListBlobsOptions listBlobsOptions = new ListBlobsOptions().setPrefix(getListPrefix(directoryToDownload));
        return blobContainerAsyncClient.listBlobs(listBlobsOptions);
    }

    private String getListPrefix(FileReference directoryToDownload) {
        return config.getPrefix() + directoryToDownload.getRelativePath();
    }

    @Override
    public void close() {
        // Closing Azure Blob Clients is not required as the underlying netty connection pool
        // handles the same for the apps.
        // Ref: https://github.com/Azure/azure-sdk-for-java/issues/17903
        // Hence this implementation is a no op.
    }

    private static void runBlockingWithExceptionHandling(Runnable runnable) throws HyracksDataException {
        try {
            runnable.run();
        } catch (Exception e) {
            if (ExceptionUtils.causedByInterrupt(e)) {
                Thread.currentThread().interrupt();
            }
            throw HyracksDataException.create(e);
        }
    }
}
