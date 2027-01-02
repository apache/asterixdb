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
import java.net.URI;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import org.apache.asterix.cloud.clients.AbstractParallelDownloader;
import org.apache.asterix.cloud.clients.DownloadStaging;
import org.apache.asterix.cloud.clients.profiler.IRequestProfilerLimiter;
import org.apache.asterix.common.storage.ObjectStoreTraffic;
import org.apache.asterix.external.util.traffic.S3TrafficInterceptor;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.hyracks.util.annotations.ThreadSafe;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import io.netty.handler.ssl.SslProvider;
import software.amazon.awssdk.http.SdkHttpConfigurationOption;
import software.amazon.awssdk.http.async.SdkAsyncHttpClient;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.http.nio.netty.SdkEventLoopGroup;
import software.amazon.awssdk.http.nio.netty.internal.CustomResolverBootstrapProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;
import software.amazon.awssdk.services.s3.S3CrtAsyncClientBuilder;
import software.amazon.awssdk.services.s3.crt.S3CrtHttpConfiguration;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.transfer.s3.S3TransferManager;
import software.amazon.awssdk.transfer.s3.model.CompletedDirectoryDownload;
import software.amazon.awssdk.transfer.s3.model.CompletedFileDownload;
import software.amazon.awssdk.transfer.s3.model.DirectoryDownload;
import software.amazon.awssdk.transfer.s3.model.DownloadDirectoryRequest;
import software.amazon.awssdk.transfer.s3.model.DownloadFileRequest;
import software.amazon.awssdk.transfer.s3.model.FailedFileDownload;
import software.amazon.awssdk.transfer.s3.model.FileDownload;
import software.amazon.awssdk.utils.AttributeMap;

/**
 * Parallel S3 downloader with optional custom DNS resolution.
 */
@ThreadSafe
class S3ParallelDownloader extends AbstractParallelDownloader {
    private static final Logger LOGGER = LogManager.getLogger();
    static final String CRT_CERTIFICATES_MESSAGE =
            "The crt S3 parallel downloader client cannot use custom certificates; use the async or sync client type";
    private final String bucket;
    private final S3AsyncClient s3AsyncClient;
    private final S3TransferManager transferManager;
    // true when the client counts nothing itself and each download must be reported by a transfer listener; set
    // where the client is built, so every download is counted by exactly one of the two
    private final boolean reportDownloads;
    private final S3ClientConfig config;
    private final IRequestProfilerLimiter profiler;
    // Shared event loop group (reused across Netty client instances if multiple downloaders are created)
    private static final SdkEventLoopGroup SHARED_EVENT_LOOP = SdkEventLoopGroup.builder()
            .numberOfThreads(Math.max(2, Runtime.getRuntime().availableProcessors())).build();

    S3ParallelDownloader(String bucket, IOManager ioManager, S3ClientConfig config, IRequestProfilerLimiter profiler) {
        this.bucket = bucket;
        this.config = config;
        this.profiler = profiler;
        DownloadClient client = createAsyncClient(config);
        this.s3AsyncClient = client.s3AsyncClient;
        this.reportDownloads = client.reportedByListener;
        this.transferManager = createS3TransferManager(s3AsyncClient);
    }

    @Override
    public void downloadFiles(Collection<FileReference> toDownload) throws HyracksDataException {
        downloadOnce(toDownload, this::downloadFilesAndWait);
    }

    @Override
    public void downloadFilesWithRetry(Collection<FileReference> toDownload) throws HyracksDataException {
        retryFailedFiles(toDownload, this::downloadFilesAndWait);
    }

    @Override
    public Set<FileReference> downloadDirectories(Collection<FileReference> toDownload)
            throws HyracksDataException, ExecutionException, InterruptedException {
        try (DownloadStaging staging = new DownloadStaging()) {
            Map<FileReference, CompletableFuture<CompletedDirectoryDownload>> downloads =
                    startDownloadingDirectories(toDownload, staging);
            return waitForDirectoryDownloads(downloads, staging);
        }
    }

    @Override
    protected String getPrefix() {
        return config.getPrefix();
    }

    @Override
    public void close() {
        transferManager.close();
        s3AsyncClient.close();
        // Do NOT close SHARED_EVENT_LOOP here (shared globally). Provide a separate shutdown hook if needed.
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
        Map<FileReference, CompletableFuture<CompletedFileDownload>> downloads = new HashMap<>();
        int maxPending = config.getRequestsMaxPendingHttpConnections();
        staging.createDirectories(toDownload);
        for (FileReference fileReference : toDownload) {
            // multipart download
            profiler.objectGet();

            // GetObjectRequest
            GetObjectRequest.Builder requestBuilder = GetObjectRequest.builder();
            requestBuilder.bucket(bucket);
            requestBuilder.key(config.getPrefix() + fileReference.getRelativePath());

            // Download object
            DownloadFileRequest.Builder builder = DownloadFileRequest.builder();
            builder.getObjectRequest(requestBuilder.build());
            builder.destination(staging.getPath(fileReference));
            if (reportDownloads) {
                builder.addTransferListener(new S3DownloadMetricsListener());
            }

            FileDownload fileDownload = transferManager.downloadFile(builder.build());
            downloads.put(fileReference, fileDownload.completionFuture());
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

    private static void waitForFileDownloads(Map<FileReference, CompletableFuture<CompletedFileDownload>> downloads,
            Map<FileReference, Throwable> failed, DownloadStaging staging) throws InterruptedException {
        for (Map.Entry<FileReference, CompletableFuture<CompletedFileDownload>> download : downloads.entrySet()) {
            try {
                download.getValue().get();
                staging.publish(download.getKey());
            } catch (ExecutionException e) {
                failed.put(download.getKey(), e.getCause());
            } catch (IOException e) {
                failed.put(download.getKey(), e);
            } catch (InterruptedException e) {
                // the SDK forwards the cancellation to the request, so an interrupted caller leaves no download
                // running or retrying after this has returned
                downloads.values().forEach(future -> future.cancel(true));
                throw e;
            }
        }
    }

    private Map<FileReference, CompletableFuture<CompletedDirectoryDownload>> startDownloadingDirectories(
            Collection<FileReference> toDownload, DownloadStaging staging) {
        Map<FileReference, CompletableFuture<CompletedDirectoryDownload>> downloads = new HashMap<>();
        for (FileReference fileReference : toDownload) {
            DownloadDirectoryRequest.Builder builder = DownloadDirectoryRequest.builder();
            builder.bucket(bucket);
            builder.destination(staging.getPath(fileReference));
            // check behavior regarding directory objects
            builder.listObjectsV2RequestTransformer(
                    l -> l.prefix(config.getPrefix() + fileReference.getRelativePath()));
            if (reportDownloads) {
                builder.downloadFileRequestTransformer(f -> f.addTransferListener(new S3DownloadMetricsListener()));
            }
            DirectoryDownload directoryDownload = transferManager.downloadDirectory(builder.build());
            downloads.put(fileReference, directoryDownload.completionFuture());
        }
        return downloads;
    }

    private Set<FileReference> waitForDirectoryDownloads(
            Map<FileReference, CompletableFuture<CompletedDirectoryDownload>> downloads, DownloadStaging staging)
            throws ExecutionException, InterruptedException, HyracksDataException {
        Set<FileReference> failedFiles = new HashSet<>();
        for (Map.Entry<FileReference, CompletableFuture<CompletedDirectoryDownload>> download : downloads.entrySet()) {
            // multipart download
            profiler.objectMultipartDownload();
            CompletedDirectoryDownload completedDirectoryDownload = download.getValue().get();
            for (FailedFileDownload failedFileDownload : completedDirectoryDownload.failedTransfers()) {
                failedFiles.add(staging.getDestination(download.getKey().getDeviceHandle(),
                        failedFileDownload.request().destination()));
            }
        }
        try {
            for (FileReference file : staging.getStagedFiles()) {
                if (!failedFiles.contains(file)) {
                    staging.publish(file);
                }
            }
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
        return failedFiles;
    }

    /**
     * Whether downloads go through a {@link S3DownloadMetricsListener}. Exactly one of the client's interceptors
     * and that listener counts a download's bytes and request.
     */
    boolean reportsDownloadsByListener() {
        return reportDownloads;
    }

    /**
     * Builds the client, and decides in the same place how its downloads are counted: the CRT client takes no
     * execution interceptor, so it is reported by a transfer listener; the async client carries the metrics and
     * traffic interceptors, so a listener would count every download a second time.
     */
    private static DownloadClient createAsyncClient(S3ClientConfig config) {
        S3ClientConfig.S3ParallelDownloaderClientType parallelDownloaderClientType =
                config.getParallelDownloaderClientType();
        if (parallelDownloaderClientType == S3ClientConfig.S3ParallelDownloaderClientType.CRT) {
            return new DownloadClient(createS3CrtAsyncClient(config), true);
        }
        return new DownloadClient(createS3AsyncClient(config), false);
    }

    private static final class DownloadClient {
        private final S3AsyncClient s3AsyncClient;
        private final boolean reportedByListener;

        private DownloadClient(S3AsyncClient s3AsyncClient, boolean reportedByListener) {
            this.s3AsyncClient = s3AsyncClient;
            this.reportedByListener = reportedByListener;
        }
    }

    private static S3AsyncClient createS3AsyncClient(S3ClientConfig config) {
        S3AsyncClientBuilder builder = S3AsyncClient.builder();
        builder.credentialsProvider(config.createCredentialsProvider());
        builder.region(Region.of(config.getRegion()));
        builder.forcePathStyle(config.isForcePathStyle());
        if (config.getEndpoint() != null && !config.getEndpoint().isEmpty()) {
            builder.endpointOverride(URI.create(config.getEndpoint()));
        }
        AttributeMap.Builder httpOptions = AttributeMap.builder();
        if (config.isDisableSslVerify()) {
            httpOptions.put(SdkHttpConfigurationOption.TRUST_ALL_CERTIFICATES, true);
        }
        if (config.getRequestsMaxHttpConnections() > 0) {
            httpOptions.put(SdkHttpConfigurationOption.MAX_CONNECTIONS, config.getRequestsMaxHttpConnections());
        }
        if (config.getRequestsMaxPendingHttpConnections() > 0) {
            httpOptions.put(SdkHttpConfigurationOption.MAX_PENDING_CONNECTION_ACQUIRES,
                    config.getRequestsMaxPendingHttpConnections());
        }
        if (config.getRequestsHttpConnectionAcquireTimeout() > 0) {
            httpOptions.put(SdkHttpConfigurationOption.CONNECTION_ACQUIRE_TIMEOUT,
                    Duration.ofSeconds(config.getRequestsHttpConnectionAcquireTimeout()));
        }
        if (config.getS3ReadTimeoutInSeconds() > 0) {
            httpOptions.put(SdkHttpConfigurationOption.READ_TIMEOUT,
                    Duration.ofSeconds(config.getS3ReadTimeoutInSeconds()));
        }

        NettyNioAsyncHttpClient.Builder nettyBuilder =
                NettyNioAsyncHttpClient.builder().eventLoopGroup(SHARED_EVENT_LOOP);

        if (config.getMaxIdleSeconds() > 0) {
            nettyBuilder.connectionMaxIdleTime(Duration.ofSeconds(config.getMaxIdleSeconds()));
        }
        if (config.getMaxLifetimeSeconds() > 0) {
            nettyBuilder.connectionTimeToLive(Duration.ofSeconds(config.getMaxLifetimeSeconds()));
        }

        if (config.isDisableSslVerify()) {
            // with netty-tcnative present Netty defaults to BoringSSL, which enforces the server certificate's
            // keyUsage inside the handshake, past the trust manager; it would refuse an endpoint the synchronous
            // client (JDK TLS, same trust-all setting) accepts, so match that client's TLS stack
            nettyBuilder.sslProvider(SslProvider.JDK);
        } else if (!config.getCertificates().isEmpty()) {
            nettyBuilder.tlsTrustManagersProvider(S3TrustManagerProvider.create(config.getCertificates()));
        }

        SdkAsyncHttpClient nettyClient = nettyBuilder.buildWithDefaults(httpOptions.build());
        if (config.useRoundRobinDnsResolver()) {
            try {
                CustomResolverBootstrapProvider.bindTo(nettyClient, new RoundRobinAddressResolverGroup());
            } catch (Exception e) {
                LOGGER.warn(
                        "failed to bind RoundRobinDnsBootstrapProvider to Netty client, falling back to default resolver",
                        e);
            }
        }

        builder.httpClient(nettyClient);
        builder.overrideConfiguration(c -> c.addExecutionInterceptor(S3RequestMetricsInterceptor.INSTANCE)
                .addExecutionInterceptor(new S3TrafficInterceptor(ObjectStoreTraffic.REMOTE_STORAGE)));
        return builder.build();
    }

    private static S3AsyncClient createS3CrtAsyncClient(S3ClientConfig config) {
        if (!config.getCertificates().isEmpty()) {
            // the CRT client has no hook for a custom trust store, so a client built here would fail every TLS
            // handshake against the endpoint the certificates were configured for; refuse rather than warn
            throw new IllegalArgumentException(CRT_CERTIFICATES_MESSAGE);
        }
        S3CrtAsyncClientBuilder builder = S3AsyncClient.crtBuilder();
        builder.credentialsProvider(config.createCredentialsProvider());
        builder.region(Region.of(config.getRegion()));
        builder.forcePathStyle(config.isForcePathStyle());
        if (config.getEndpoint() != null && !config.getEndpoint().isEmpty()) {
            builder.endpointOverride(URI.create(config.getEndpoint()));
        }
        if (config.isDisableSslVerify()) {
            builder.httpConfiguration(S3CrtHttpConfiguration.builder().trustAllCertificatesEnabled(true).build());
        }
        return builder.build();
    }

    private S3TransferManager createS3TransferManager(S3AsyncClient s3AsyncClient) {
        return S3TransferManager.builder().s3Client(s3AsyncClient).build();
    }

}
