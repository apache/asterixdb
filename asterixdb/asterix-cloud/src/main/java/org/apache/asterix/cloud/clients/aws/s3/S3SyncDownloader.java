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
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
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
import org.apache.asterix.cloud.clients.profiler.IRequestProfilerLimiter;
import org.apache.commons.io.FileUtils;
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
        Map<FileReference, Throwable> failed = new HashMap<>();
        Map<FileReference, Future<?>> downloads = new HashMap<>();
        int maxPending = config.getRequestsMaxPendingHttpConnections();
        createParentDirectories(toDownload);
        for (FileReference fileReference : toDownload) {
            profiler.objectGet();
            Future<?> future;
            try {
                future = executorService.submit(() -> {
                    downloadFile(fileReference);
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
                waitForFileDownloads(downloads, failed);
                downloads.clear();
            }
        }
        if (!downloads.isEmpty()) {
            waitForFileDownloads(downloads, failed);
        }
        return failed;
    }

    private static void waitForFileDownloads(Map<FileReference, Future<?>> downloads,
            Map<FileReference, Throwable> failed) throws InterruptedException {
        for (Map.Entry<FileReference, Future<?>> download : downloads.entrySet()) {
            try {
                download.getValue().get();
            } catch (ExecutionException e) {
                failed.put(download.getKey(), e.getCause());
            } catch (InterruptedException e) {
                // stops the downloads not yet started; one already blocked in a socket read ends at its read timeout
                downloads.values().forEach(future -> future.cancel(true));
                throw e;
            }
        }
    }

    private void downloadFile(FileReference fileReference) throws HyracksDataException {
        GetObjectRequest request = GetObjectRequest.builder().bucket(bucket)
                .key(config.getPrefix() + fileReference.getRelativePath()).build();

        Path targetPath = fileReference.getFile().toPath();
        boolean opened = false;
        try (ResponseInputStream<GetObjectResponse> response = s3Client.getObject(request)) {
            try (OutputStream outputStream = Files.newOutputStream(targetPath, StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                opened = true;
                response.transferTo(outputStream);
            }
        } catch (IOException e) {
            deleteIfOpened(fileReference, opened);
            throw HyracksDataException.create(e);
        } catch (RuntimeException e) {
            deleteIfOpened(fileReference, opened);
            throw e;
        }
    }

    private static void deleteIfOpened(FileReference fileReference, boolean opened) {
        // deleted by the download itself, not left to its caller: a directory download has no caller that cleans up
        // after it, and a download that outlives an interrupted caller fails after that caller's cleanup. Only if it
        // opened the file, though: a failure before that, such as getObject's, may come after another caller has
        // completed the file, and it wrote nothing that needs removing.
        if (opened) {
            deletePartialDownload(fileReference);
        }
    }

    @Override
    public Set<FileReference> downloadDirectories(Collection<FileReference> toDownload)
            throws IOException, ExecutionException, InterruptedException {
        Set<FileReference> failedFiles;
        failedFiles = downloadDirectoriesAndWait(toDownload);
        return failedFiles;
    }

    private Set<FileReference> downloadDirectoriesAndWait(Collection<FileReference> toDownload)
            throws IOException, ExecutionException, InterruptedException {
        Set<FileReference> failedFiles = ConcurrentHashMap.newKeySet();
        List<Future<?>> downloads = new ArrayList<>();

        int maxPending = config.getRequestsMaxPendingHttpConnections();
        List<FileReference> downloadTargets = new ArrayList<>();
        for (FileReference fileReference : toDownload) {
            profiler.objectMultipartDownload();
            String prefix = config.getPrefix() + fileReference.getRelativePath();
            List<S3Object> objects = S3ClientUtils.listS3Objects(s3Client, bucket, prefix);
            for (S3Object s3Object : objects) {
                downloadTargets.add(toLocalFile(fileReference, s3Object.key()));
            }
        }

        for (FileReference targetFile : downloadTargets) {
            FileUtils.createParentDirectories(targetFile.getFile());

            Future<Void> future;
            try {
                future = executorService.submit(() -> {
                    try {
                        profiler.objectGet();
                        downloadFile(targetFile);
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
            downloads.add(future);

            if (maxPending > 0 && downloads.size() >= maxPending) {
                waitForDirectoryFileDownloads(downloads);
                downloads.clear();
            }
        }

        if (!downloads.isEmpty()) {
            waitForDirectoryFileDownloads(downloads);
        }

        return failedFiles;
    }

    private void waitForDirectoryFileDownloads(List<Future<?>> downloads)
            throws ExecutionException, InterruptedException {
        for (Future<?> download : downloads) {
            download.get();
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
