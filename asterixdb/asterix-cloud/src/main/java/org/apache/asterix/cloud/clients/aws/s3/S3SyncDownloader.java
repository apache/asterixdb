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

import org.apache.asterix.cloud.clients.AbstractParallelDownloader;
import org.apache.asterix.cloud.clients.profiler.IRequestProfilerLimiter;
import org.apache.commons.io.FileUtils;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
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
        this.executorService = Executors.newCachedThreadPool();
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
        for (FileReference fileReference : toDownload) {
            profiler.objectGet();
            FileUtils.createParentDirectories(fileReference.getFile());
            Future<?> future = executorService.submit(() -> {
                downloadFile(fileReference);
                return null;
            });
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
        try (ResponseInputStream<GetObjectResponse> response = s3Client.getObject(request);
                OutputStream outputStream = Files.newOutputStream(targetPath, StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {

            response.transferTo(outputStream);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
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

            Future<Void> future = executorService.submit(() -> {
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
        s3Client.close();
    }
}
