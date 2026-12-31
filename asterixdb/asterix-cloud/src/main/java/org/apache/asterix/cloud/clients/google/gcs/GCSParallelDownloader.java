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
package org.apache.asterix.cloud.clients.google.gcs;

import static org.apache.asterix.external.util.google.GCSConstants.DEFAULT_NO_RETRY_ON_THREAD_INTERRUPT_STRATEGY;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import org.apache.asterix.cloud.clients.AbstractParallelDownloader;
import org.apache.asterix.cloud.clients.DownloadStaging;
import org.apache.asterix.cloud.clients.profiler.IRequestProfilerLimiter;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.util.InvokeUtil;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.api.gax.paging.Page;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.transfermanager.DownloadJob;
import com.google.cloud.storage.transfermanager.DownloadResult;
import com.google.cloud.storage.transfermanager.ParallelDownloadConfig;
import com.google.cloud.storage.transfermanager.TransferManager;
import com.google.cloud.storage.transfermanager.TransferManagerConfig;
import com.google.cloud.storage.transfermanager.TransferStatus;

public class GCSParallelDownloader extends AbstractParallelDownloader {
    private static final Logger LOGGER = LogManager.getLogger();
    private final String bucket;
    private final Storage gcsClient;
    private final TransferManager transferManager;
    private final IRequestProfilerLimiter profiler;
    private final GCSClientConfig config;

    public GCSParallelDownloader(String bucket, IOManager ioManager, GCSClientConfig config,
            IRequestProfilerLimiter profiler) throws HyracksDataException {
        this.bucket = bucket;
        this.profiler = profiler;
        StorageOptions.Builder builder = StorageOptions.newBuilder();
        builder.setStorageRetryStrategy(DEFAULT_NO_RETRY_ON_THREAD_INTERRUPT_STRATEGY);
        if (config.getEndpoint() != null && !config.getEndpoint().isEmpty()) {
            builder.setHost(config.getEndpoint());
        }
        builder.setCredentials(config.createCredentialsProvider());
        builder.setTransportOptions(GCSCloudClient.transportOptions(config));
        this.gcsClient = builder.build().getService();
        this.transferManager =
                TransferManagerConfig.newBuilder().setStorageOptions(builder.build()).build().getService();
        this.config = config;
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
            throws IOException {
        try (DownloadStaging staging = new DownloadStaging()) {
            return downloadFilesAndWait(toDownload, staging);
        }
    }

    private Map<FileReference, Throwable> downloadFilesAndWait(Collection<FileReference> toDownload,
            DownloadStaging staging) throws IOException {
        ParallelDownloadConfig.Builder downConfig =
                ParallelDownloadConfig.newBuilder().setBucketName(bucket).setStripPrefix(stripPrefix());

        Map<Path, List<BlobInfo>> pathListMap = new HashMap<>();
        // per download directory: the same relative path on two IO devices names the same blob
        Map<Path, Map<String, FileReference>> filesByBlobName = new HashMap<>();
        staging.createDirectories(toDownload);
        for (FileReference fileReference : toDownload) {
            profiler.objectGet();
            Path stagingRoot = staging.getRoot(fileReference.getDeviceHandle());
            String blobName = config.getPrefix() + fileReference.getRelativePath();
            addToMap(pathListMap, stagingRoot, BlobInfo.newBuilder(BlobId.of(bucket, blobName)).build());
            filesByBlobName.computeIfAbsent(stagingRoot, k -> new HashMap<>()).put(blobName, fileReference);
        }
        Map<Path, DownloadJob> downloadJobs = new HashMap<>();
        for (Map.Entry<Path, List<BlobInfo>> entry : pathListMap.entrySet()) {
            downloadJobs.put(entry.getKey(), transferManager.downloadBlobs(entry.getValue(),
                    downConfig.setDownloadDirectory(entry.getKey()).build()));
        }
        Map<FileReference, Throwable> failed = new HashMap<>();
        for (Map.Entry<Path, DownloadJob> job : downloadJobs.entrySet()) {
            for (DownloadResult result : job.getValue().getDownloadResults()) {
                String blobName = result.getInput().getName();
                FileReference file = filesByBlobName.get(job.getKey()).get(blobName);
                if (result.getStatus() == TransferStatus.SUCCESS) {
                    try {
                        staging.publish(file);
                    } catch (IOException e) {
                        failed.put(file, e);
                    }
                } else {
                    Exception cause = result.getException();
                    failed.put(file, cause != null ? cause
                            : new IOException("download of " + blobName + " ended with status " + result.getStatus()));
                }
            }
        }
        return failed;
    }

    @Override
    public Set<FileReference> downloadDirectories(Collection<FileReference> toDownload) throws IOException {
        try (DownloadStaging staging = new DownloadStaging()) {
            return downloadDirectories(toDownload, staging);
        }
    }

    private Set<FileReference> downloadDirectories(Collection<FileReference> toDownload, DownloadStaging staging)
            throws IOException {
        Set<FileReference> failedFiles = new HashSet<>();
        ParallelDownloadConfig.Builder config =
                ParallelDownloadConfig.newBuilder().setBucketName(bucket).setStripPrefix(stripPrefix());

        Map<Path, List<BlobInfo>> pathListMap = new HashMap<>();
        // any requested directory on a device, to map a blob downloaded for that device back onto it
        Map<Path, FileReference> directoryByStagingRoot = new HashMap<>();
        for (FileReference fileReference : toDownload) {
            profiler.objectMultipartDownload();
            Path stagingRoot = staging.getRoot(fileReference.getDeviceHandle());
            directoryByStagingRoot.putIfAbsent(stagingRoot, fileReference);
            Page<Blob> blobs = gcsClient.list(bucket,
                    Storage.BlobListOption.prefix(this.config.getPrefix() + fileReference.getRelativePath()));
            for (Blob blob : blobs.iterateAll()) {
                addToMap(pathListMap, stagingRoot, blob.asBlobInfo());
            }
        }
        Map<Path, DownloadJob> downloadJobs = new HashMap<>();
        for (Map.Entry<Path, List<BlobInfo>> entry : pathListMap.entrySet()) {
            ParallelDownloadConfig parallelDownloadConfig = config.setDownloadDirectory(entry.getKey()).build();
            downloadJobs.put(entry.getKey(), transferManager.downloadBlobs(entry.getValue(), parallelDownloadConfig));
        }
        for (Map.Entry<Path, DownloadJob> job : downloadJobs.entrySet()) {
            for (DownloadResult result : job.getValue().getDownloadResults()) {
                FileReference file = toLocalFile(directoryByStagingRoot.get(job.getKey()), result.getInput().getName());
                if (result.getStatus() == TransferStatus.SUCCESS) {
                    staging.publish(file);
                } else {
                    LOGGER.info("Failed to download file {}: {}", file, result.getStatus(), result.getException());
                    failedFiles.add(file);
                }
            }
        }
        return failedFiles;
    }

    /**
     * The transfer manager removes the strip prefix from a blob name as a regular expression, while the prefix is a
     * path, whose regex metacharacters must match themselves.
     */
    private String stripPrefix() {
        return Pattern.quote(config.getPrefix());
    }

    @Override
    protected String getPrefix() {
        return config.getPrefix();
    }

    @Override
    public void close() throws HyracksDataException {
        InvokeUtil.tryWithCleanupsAsHyracks(transferManager::close, gcsClient::close);
    }

    private <K, V> void addToMap(Map<K, List<V>> map, K key, V value) {
        map.computeIfAbsent(key, k -> new ArrayList<>()).add(value);
    }
}
