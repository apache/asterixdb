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
package org.apache.asterix.cloud.clients.aws.s3;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.asterix.cloud.clients.AbstractParallelDownloader;
import org.apache.asterix.cloud.clients.DownloadStaging;
import org.apache.asterix.cloud.clients.profiler.IRequestProfilerLimiter;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.control.common.utils.HyracksThreadFactory;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.hyracks.util.annotations.ThreadSafe;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Object;

@ThreadSafe
public class S3SyncDownloader extends AbstractParallelDownloader {
    private static final Logger LOGGER = LogManager.getLogger();
    // long enough for idle pool threads to exit, so none outlives close()
    private static final long CLOSE_TIMEOUT_SECONDS = 2;

    private final String bucket;
    private final S3Client s3Client;
    private final S3ClientConfig config;
    private final IRequestProfilerLimiter profiler;
    private final ExecutorService executorService;

    S3SyncDownloader(String bucket, IOManager ioManager, S3ClientConfig config, IRequestProfilerLimiter profiler) {
        this.bucket = bucket;
        this.config = config;
        this.profiler = profiler;
        this.s3Client = (S3Client) S3CloudClient.buildClient(config).getConsumingClient();
        // daemon threads: a downloader that is never closed must not keep its process from exiting
        this.executorService = Executors.newCachedThreadPool(new HyracksThreadFactory("s3-sync-downloader"));
    }

    @Override
    public void downloadFiles(Collection<FileReference> toDownload) throws HyracksDataException {
        downloadOnce(toDownload, this::downloadFilesAndWait);
    }

    @Override
    public void downloadFilesWithRetry(Collection<FileReference> toDownload) throws HyracksDataException {
        retryFailedFiles(toDownload, this::downloadFilesAndWait);
    }

    private Map<FileReference, Throwable> downloadFilesAndWait(Collection<FileReference> toDownload)
            throws IOException, InterruptedException {
        try (DownloadStaging staging = new DownloadStaging()) {
            return downloadFilesAndWait(toDownload, staging);
        }
    }

    private Map<FileReference, Throwable> downloadFilesAndWait(Collection<FileReference> toDownload,
            DownloadStaging staging) throws IOException, InterruptedException {
        Map<FileReference, Throwable> failed = new HashMap<>();
        Map<FileReference, Future<?>> downloads = new HashMap<>();
        int maxPending = config.getRequestsMaxPendingHttpConnections();
        staging.createDirectories(toDownload);
        for (FileReference fileReference : toDownload) {
            profiler.objectGet();
            Path stagedPath = staging.getPath(fileReference);
            Future<?> future;
            try {
                future = executorService.submit(() -> {
                    downloadFile(fileReference, stagedPath);
                    return null;
                });
            } catch (RejectedExecutionException e) {
                // close() shut the pool down: report the file as failed, in the contract's terms, with a cause that is
                // not worth retrying, since a closed downloader stays closed
                failed.put(fileReference, new IllegalStateException("the S3 sync downloader is closed", e));
                continue;
            }
            downloads.put(fileReference, future);

            if (maxPending > 0 && downloads.size() >= maxPending) {
                waitForFileDownloads(downloads, failed, staging);
                downloads.clear();
            }
        }
        if (!downloads.isEmpty()) {
            waitForFileDownloads(downloads, failed, staging);
        }
        return failed;
    }

    private static void waitForFileDownloads(Map<FileReference, Future<?>> downloads,
            Map<FileReference, Throwable> failed, DownloadStaging staging) throws InterruptedException {
        for (Map.Entry<FileReference, Future<?>> download : downloads.entrySet()) {
            try {
                download.getValue().get();
                // moved here, not by the download: one that outlives an interrupted caller must not replace the file
                staging.publish(download.getKey());
            } catch (ExecutionException e) {
                failed.put(download.getKey(), e.getCause());
            } catch (IOException e) {
                failed.put(download.getKey(), e);
            } catch (InterruptedException e) {
                // stops the downloads not yet started; one already blocked in a socket read ends at its read timeout
                downloads.values().forEach(future -> future.cancel(true));
                throw e;
            }
        }
    }

    private void downloadFile(FileReference fileReference, Path stagedPath) throws HyracksDataException {
        GetObjectRequest request = GetObjectRequest.builder().bucket(bucket)
                .key(config.getPrefix() + fileReference.getRelativePath()).build();
        try (ResponseInputStream<GetObjectResponse> response = s3Client.getObject(request);
                OutputStream outputStream =
                        Files.newOutputStream(stagedPath, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            response.transferTo(outputStream);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    @Override
    public Set<FileReference> downloadDirectories(Collection<FileReference> toDownload)
            throws IOException, ExecutionException, InterruptedException {
        try (DownloadStaging staging = new DownloadStaging()) {
            return downloadDirectoriesAndWait(toDownload, staging);
        }
    }

    private Set<FileReference> downloadDirectoriesAndWait(Collection<FileReference> toDownload, DownloadStaging staging)
            throws IOException, ExecutionException, InterruptedException {
        Set<FileReference> failedFiles = ConcurrentHashMap.newKeySet();
        Map<FileReference, Future<?>> downloads = new HashMap<>();

        int maxPending = config.getRequestsMaxPendingHttpConnections();
        // a set: the prefix of one directory can match the objects of another (partition_1 and partition_10)
        Set<FileReference> downloadTargets = new LinkedHashSet<>();
        for (FileReference fileReference : toDownload) {
            profiler.objectMultipartDownload();
            String prefix = config.getPrefix() + fileReference.getRelativePath();
            List<S3Object> objects = S3ClientUtils.listS3Objects(s3Client, bucket, prefix);
            for (S3Object s3Object : objects) {
                downloadTargets.add(toLocalFile(fileReference, s3Object.key()));
            }
        }

        staging.createDirectories(downloadTargets);
        for (FileReference targetFile : downloadTargets) {
            Path stagedPath = staging.getPath(targetFile);
            Future<Void> future;
            try {
                future = executorService.submit(() -> {
                    try {
                        profiler.objectGet();
                        downloadFile(targetFile, stagedPath);
                    } catch (IOException e) {
                        // Record failed file
                        failedFiles.add(targetFile);
                        LOGGER.info("Failed to download file using sync client: {}", targetFile, e);
                    }
                    return null;
                });
            } catch (RejectedExecutionException e) {
                // close() shut the pool down: not reported as a failed file, which downloadDirectoriesWithRetry would
                // repeat for its whole retry budget, since a closed downloader stays closed
                throw new IllegalStateException("the S3 sync downloader is closed", e);
            }
            downloads.put(targetFile, future);

            if (maxPending > 0 && downloads.size() >= maxPending) {
                waitForDirectoryFileDownloads(downloads, failedFiles, staging);
                downloads.clear();
            }
        }

        if (!downloads.isEmpty()) {
            waitForDirectoryFileDownloads(downloads, failedFiles, staging);
        }

        return failedFiles;
    }

    private static void waitForDirectoryFileDownloads(Map<FileReference, Future<?>> downloads,
            Set<FileReference> failedFiles, DownloadStaging staging)
            throws IOException, ExecutionException, InterruptedException {
        for (Map.Entry<FileReference, Future<?>> download : downloads.entrySet()) {
            download.getValue().get();
            if (!failedFiles.contains(download.getKey())) {
                staging.publish(download.getKey());
            }
        }
    }

    @Override
    protected String getPrefix() {
        return config.getPrefix();
    }

    @Override
    public void close() throws HyracksDataException {
        executorService.shutdownNow();
        try {
            s3Client.close();
        } finally {
            awaitPoolTermination();
        }
    }

    private void awaitPoolTermination() {
        try {
            if (!executorService.awaitTermination(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                // a download blocked waiting for a response ignores the interrupt and ends at the client's read
                // timeout; its thread is a daemon thread, so it cannot hold the process open meanwhile
                LOGGER.info("S3 sync downloader threads still running {} s after close", CLOSE_TIMEOUT_SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
