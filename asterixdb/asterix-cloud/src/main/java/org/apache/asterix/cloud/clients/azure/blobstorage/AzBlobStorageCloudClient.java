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

import static org.apache.asterix.external.util.azure.AzureUtils.IS_AZURITE_EMULATOR;
import static org.apache.asterix.external.util.azure.blob.BlobUtils.disableSslVerify;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilenameFilter;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.asterix.cloud.CloudResettableInputStream;
import org.apache.asterix.cloud.IWriteBufferProvider;
import org.apache.asterix.cloud.clients.CloudFile;
import org.apache.asterix.cloud.clients.ICloudBufferedWriter;
import org.apache.asterix.cloud.clients.ICloudClient;
import org.apache.asterix.cloud.clients.ICloudGuardian;
import org.apache.asterix.cloud.clients.ICloudWriter;
import org.apache.asterix.cloud.clients.IParallelDownloader;
import org.apache.asterix.cloud.clients.RetiredClients;
import org.apache.asterix.cloud.clients.profiler.CountRequestProfilerLimiter;
import org.apache.asterix.cloud.clients.profiler.IRequestProfilerLimiter;
import org.apache.asterix.cloud.clients.profiler.RequestLimiterNoOpProfiler;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.common.storage.ObjectStoreTraffic;
import org.apache.asterix.external.util.azure.AzureConstants;
import org.apache.asterix.external.util.azure.AzureUtils;
import org.apache.asterix.external.util.traffic.AzTrafficPolicy;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.cloud.io.ICloudProperties;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.core.http.rest.PagedIterable;
import com.azure.core.util.BinaryData;
import com.azure.storage.blob.BlobAsyncClient;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceAsyncClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.AccessTier;
import com.azure.storage.blob.models.BlobErrorCode;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobListDetails;
import com.azure.storage.blob.models.BlobRange;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.models.ListBlobsOptions;
import com.azure.storage.blob.options.BlobParallelUploadOptions;
import com.azure.storage.common.StorageSharedKeyCredential;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;

public class AzBlobStorageCloudClient implements ICloudClient {

    private static final String BUCKET_ROOT_PATH = "";
    private final ICloudGuardian guardian;
    private volatile BlobContainerClient blobContainerClient;
    private volatile ConnectionProvider syncConnProvider;
    private volatile BlobContainerAsyncClient blobContainerAsyncClient;
    private volatile ConnectionProvider asyncConnProvider;
    private volatile AzBlobStorageClientConfig config;
    private final IRequestProfilerLimiter profiler;
    private final AzureRequestRateLimiter limiter;
    private final RetiredClients retiredClients = new RetiredClients();
    private static final Logger LOGGER = LogManager.getLogger();
    private volatile AccessTier accessTier;

    public AzBlobStorageCloudClient(AzBlobStorageClientConfig config, ICloudGuardian guardian) {
        this(config, buildSyncClient(config), buildAsyncClient(config), guardian);
    }

    public AzBlobStorageCloudClient(AzBlobStorageClientConfig config, BlobServiceClient blobServiceClient,
            BlobServiceAsyncClient blobServiceAsyncClient, ICloudGuardian.NoOpCloudGuardian instance) {
        this(config, ConnectionClientPair.of(blobServiceClient, null),
                ConnectionClientPair.of(blobServiceAsyncClient, null), instance);
    }

    private AzBlobStorageCloudClient(AzBlobStorageClientConfig config,
            ConnectionClientPair<BlobServiceClient> syncClient,
            ConnectionClientPair<BlobServiceAsyncClient> asyncClient, ICloudGuardian guardian) {
        applyConfig(config, syncClient, asyncClient);
        this.guardian = guardian;
        long profilerInterval = config.getProfilerLogInterval();
        limiter = new AzureRequestRateLimiter(config);
        if (profilerInterval > 0) {
            profiler = new CountRequestProfilerLimiter(profilerInterval, limiter);
        } else {
            profiler = new RequestLimiterNoOpProfiler(limiter);
        }
        guardian.setCloudClient(this);
        LOGGER.debug("created Azure cloud client with config: {}", config);
    }

    @Override
    public int getWriteBufferSize() {
        return config.getWriteBufferSize();
    }

    @Override
    public IRequestProfilerLimiter getProfilerLimiter() {
        return profiler;
    }

    @Override
    public ICloudWriter createWriter(String bucket, String path, IWriteBufferProvider bufferProvider) {
        ICloudBufferedWriter bufferedWriter = new AzBlobStorageBufferedWriter(blobContainerClient, profiler, guardian,
                bucket, config.getPrefix() + path, config.getAccessTier());
        return new CloudResettableInputStream(bufferedWriter, bufferProvider);
    }

    @Override
    public Set<CloudFile> listObjects(String bucket, String path, FilenameFilter filter) {
        guardian.checkReadAccess(bucket, path);
        profiler.objectsList();
        PagedIterable<BlobItem> blobItems = getBlobItems(bucket, config.getPrefix() + path);
        Stream<CloudFile> cloudFileStream = mapBlobItemsToStreamOfCloudFiles(blobItems);
        return filterCloudFiles(filter, cloudFileStream);
    }

    private Set<CloudFile> filterCloudFiles(FilenameFilter filter, Stream<CloudFile> cloudFileStream) {
        if (filter == null) {
            return cloudFileStream.map(this::removeCloudPrefixFromBlobName).collect(Collectors.toSet());
        }
        return cloudFileStream.filter(cloudFile -> filter.accept(null, cloudFile.getPath()))
                .map(this::removeCloudPrefixFromBlobName).collect(Collectors.toSet());
    }

    private CloudFile removeCloudPrefixFromBlobName(CloudFile cloudFile) {
        String fullyQualifiedBlobName = cloudFile.getPath();
        fullyQualifiedBlobName = fullyQualifiedBlobName.substring(config.getPrefix().length());
        return CloudFile.of(fullyQualifiedBlobName, cloudFile.getSize());
    }

    private Stream<CloudFile> mapBlobItemsToStreamOfCloudFiles(PagedIterable<BlobItem> blobItems) {
        return blobItems.stream()
                .map(blobItem -> CloudFile.of(blobItem.getName(), blobItem.getProperties().getContentLength()));
    }

    private PagedIterable<BlobItem> getBlobItems(String bucket, String path) {
        ListBlobsOptions options =
                new ListBlobsOptions().setPrefix(path).setDetails(new BlobListDetails().setRetrieveMetadata(true));
        return blobContainerClient.listBlobs(options, null);
    }

    @Override
    public int read(String bucket, String path, long offset, ByteBuffer buffer) throws HyracksDataException {
        guardian.checkReadAccess(bucket, path);
        profiler.objectGet();
        BlobClient blobClient = blobContainerClient.getBlobClient(config.getPrefix() + path);
        ByteArrayOutputStream blobStream = new ByteArrayOutputStream(buffer.capacity());
        long rem = buffer.remaining();
        BlobRange blobRange = new BlobRange(offset, rem);
        downloadBlob(blobClient, blobStream, blobRange);
        readBlobStreamIntoBuffer(buffer, blobStream);
        if (buffer.remaining() != 0) {
            throw new IllegalStateException("Expected buffer remaining = 0, found: " + buffer.remaining());
        }
        return ((int) rem);
    }

    private void readBlobStreamIntoBuffer(ByteBuffer buffer, ByteArrayOutputStream byteArrayOutputStream)
            throws HyracksDataException {
        byte[] byteArray = byteArrayOutputStream.toByteArray();
        try {
            buffer.put(byteArray);
            byteArrayOutputStream.close();
        } catch (BufferOverflowException | ReadOnlyBufferException | IOException ex) {
            throw HyracksDataException.create(ex);
        }
    }

    private void downloadBlob(BlobClient blobClient, ByteArrayOutputStream byteArrayOutputStream, BlobRange blobRange)
            throws HyracksDataException {
        try {
            blobClient.downloadStreamWithResponse(byteArrayOutputStream, blobRange, null, null, false, null, null);
        } catch (BlobStorageException ex) {
            throw HyracksDataException.create(ex);
        }
    }

    @Override
    public byte[] readAllBytes(String bucket, String path) throws HyracksDataException {
        guardian.checkReadAccess(bucket, path);
        profiler.objectGet();
        BlobClient blobClient = blobContainerClient.getBlobClient(config.getPrefix() + path);
        try {
            BinaryData binaryData = blobClient.downloadContent();
            return binaryData.toBytes();
        } catch (BlobStorageException ex) {
            BlobErrorCode errorCode = ex.getErrorCode();
            if (BlobErrorCode.BLOB_NOT_FOUND.equals(errorCode)) {
                LOGGER.warn("Blob not found on cloud: {}", path);
                return null;
            }
            throw HyracksDataException.create(ex);
        }
    }

    @Override
    public InputStream getObjectStream(String bucket, String path, long offset, long length) {
        guardian.checkReadAccess(bucket, path);
        profiler.objectGet();
        BlobRange blobRange = new BlobRange(offset, length);
        BlobClient blobClient = blobContainerClient.getBlobClient(config.getPrefix() + path);
        try {
            return blobClient.openInputStream(blobRange, null);
        } catch (BlobStorageException ex) {
            LOGGER.error("error getting object stream for path: {}. Exception: {}", path, ex.getMessage());
            throw new IllegalStateException(ex);
        }
    }

    @Override
    public void write(String bucket, String path, byte[] data) {
        guardian.checkWriteAccess(bucket, path);
        profiler.objectWrite();
        BlobClient blobClient = blobContainerClient.getBlobClient(config.getPrefix() + path);
        BlobParallelUploadOptions options =
                new BlobParallelUploadOptions(new ByteArrayInputStream(data)).setTier(accessTier);
        blobClient.uploadWithResponse(options, null, null);
    }

    @Override
    public void copy(String bucket, String srcPath, FileReference destPath) {
        guardian.checkReadAccess(bucket, srcPath);
        profiler.objectGet();
        BlobClient srcBlobClient = blobContainerClient.getBlobClient(config.getPrefix() + srcPath);
        String srcBlobUrl = srcBlobClient.getBlobUrl();
        profiler.objectCopy();
        guardian.checkWriteAccess(bucket, destPath.getRelativePath());
        BlobClient destBlobClient = blobContainerClient.getBlobClient(destPath.getFile().getPath());
        destBlobClient.beginCopy(srcBlobUrl, null, accessTier, null, null, null, null);
    }

    @Override
    public void deleteObject(String bucket, String path) throws HyracksDataException {
        try {
            if (path.isEmpty()) {
                return;
            }
            guardian.checkWriteAccess(bucket, path);
            profiler.objectDelete();
            BlobClient blobClient = blobContainerClient.getBlobClient(config.getPrefix() + path);
            blobClient.delete();
        } catch (Exception ex) {
            throw HyracksDataException.create(ex);
        }
    }

    @Override
    public void deleteObjects(String bucket, Collection<String> paths) throws HyracksDataException {
        if (paths.isEmpty())
            return;

        List<Mono<Boolean>> deleteMonos = new ArrayList<>();
        for (String path : paths) {
            if (path != null && !path.isEmpty()) {
                BlobAsyncClient blobAsyncClient =
                        blobContainerAsyncClient.getBlobAsyncClient(config.getPrefix() + path);
                deleteMonos.add(blobAsyncClient.deleteIfExists());
            }
        }

        if (deleteMonos.isEmpty()) {
            return;
        }

        try {
            Flux.fromIterable(deleteMonos).flatMap(mono -> mono, config.getRequestsMaxPendingHttpConnections()).then()
                    .block();
        } catch (Exception ex) {
            throw new RuntimeDataException(ErrorCode.CLOUD_IO_FAILURE, "DELETE", ex, paths.toString());
        }
    }

    @Override
    public long getObjectSize(String bucket, String path) throws HyracksDataException {
        guardian.checkReadAccess(bucket, path);
        profiler.objectGet();
        try {
            BlobClient blobClient = blobContainerClient.getBlobClient(config.getPrefix() + path);
            return blobClient.getProperties().getBlobSize();
        } catch (BlobStorageException ex) {
            BlobErrorCode errorCode = ex.getErrorCode();
            if (BlobErrorCode.BLOB_NOT_FOUND.equals(errorCode)) {
                LOGGER.error("error while getting blob size; no such blob found: {} ", config.getPrefix() + path);
                return 0;
            }
            throw HyracksDataException.create(ex);
        } catch (Exception ex) {
            LOGGER.error("error getting size of the blob: {}. Exception: {}", path, ex.getMessage());
            throw HyracksDataException.create(ex);
        }
    }

    @Override
    public boolean exists(String bucket, String path) throws HyracksDataException {
        guardian.checkReadAccess(bucket, path);
        profiler.objectGet();
        try {
            BlobClient blobClient = blobContainerClient.getBlobClient(config.getPrefix() + path);
            return blobClient.exists();
        } catch (BlobStorageException ex) {
            BlobErrorCode errorCode = ex.getErrorCode();
            if (BlobErrorCode.BLOB_NOT_FOUND.equals(errorCode)) {
                return false;
            }
            throw HyracksDataException.create(ex);
        } catch (Exception ex) {
            throw HyracksDataException.create(ex);
        }
    }

    @Override
    public boolean isEmptyPrefix(String bucket, String path) {
        profiler.objectsList();
        ListBlobsOptions listBlobsOptions = new ListBlobsOptions().setPrefix(config.getPrefix() + path);
        //MAX_VALUE below represents practically no timeout
        PagedIterable<BlobItem> blobItems = blobContainerClient.listBlobs(listBlobsOptions, Duration.ofMinutes(2));
        return blobItems.stream().findAny().isEmpty();
    }

    @Override
    public IParallelDownloader createParallelDownloader(String bucket, IOManager ioManager) {
        return new AzureParallelDownloader(ioManager, blobContainerAsyncClient, profiler, config);
    }

    @Override
    public JsonNode listAsJson(ObjectMapper objectMapper, String bucket) {
        profiler.objectsList();
        PagedIterable<BlobItem> blobItems = getBlobItems(bucket, BUCKET_ROOT_PATH);
        List<BlobItem> blobs = blobItems.stream().distinct().collect(Collectors.toList());
        blobs = sortBlobItemsByName(blobs);
        return mapBlobItemsToJson(blobs, objectMapper);
    }

    private List<BlobItem> sortBlobItemsByName(List<BlobItem> blobs) {
        return blobs.stream()
                .sorted((blob1, blob2) -> String.CASE_INSENSITIVE_ORDER.compare(blob1.getName(), blob2.getName()))
                .collect(Collectors.toList());
    }

    private ArrayNode mapBlobItemsToJson(List<BlobItem> blobs, ObjectMapper objectMapper) {
        ArrayNode objectsInfo = objectMapper.createArrayNode();
        for (BlobItem blob : blobs) {
            ObjectNode objectInfo = objectsInfo.addObject();
            objectInfo.put("path", blob.getName());
            objectInfo.put("size", blob.getProperties().getContentLength());
        }
        return objectsInfo;
    }

    @Override
    public void close() {
        retiredClients.closeAll();
        // a client built from given service clients has no connection providers of its own
        if (syncConnProvider != null) {
            syncConnProvider.dispose();
        }
        if (asyncConnProvider != null) {
            asyncConnProvider.dispose();
        }
    }

    @Override
    public void reloadConfiguration(ICloudProperties newProperties) {
        AzBlobStorageClientConfig newConfig = AzBlobStorageClientConfig.of(newProperties);
        ConnectionProvider oldSyncConnProvider = syncConnProvider;
        ConnectionProvider oldAsyncConnProvider = asyncConnProvider;
        applyConfig(newConfig, buildSyncClient(newConfig), buildAsyncClient(newConfig));
        limiter.setLimits(newConfig.getWriteMaxRequestsPerSeconds(), newConfig.getReadMaxRequestsPerSeconds(),
                newConfig.getTokenAcquireTimeout());
        retiredClients.retire("Azure connection providers", () -> {
            oldSyncConnProvider.dispose();
            oldAsyncConnProvider.dispose();
        });
        LOGGER.debug("reloaded Azure cloud client with config: {}", config);
    }

    private void applyConfig(AzBlobStorageClientConfig config, ConnectionClientPair<BlobServiceClient> syncBuilder,
            ConnectionClientPair<BlobServiceAsyncClient> asyncBuilder) {
        this.config = config;
        syncConnProvider = syncBuilder.connectionProvider();
        blobContainerClient = syncBuilder.client().getBlobContainerClient(config.getContainer());
        asyncConnProvider = asyncBuilder.connectionProvider();
        blobContainerAsyncClient = asyncBuilder.client().getBlobContainerAsyncClient(config.getContainer());
        accessTier = config.getAccessTier();
    }

    @Override
    public Predicate<Exception> getObjectNotFoundExceptionPredicate() {
        return AzBlobStorageCloudClient::isNotFound;
    }

    /**
     * Matched on the status rather than the error code, both because {@link BlobStorageException#getErrorCode()}
     * returns null whenever the service omits the x-ms-error-code header and because a missing container is a 404
     * too. A wrong answer here either retries a permanent failure or, by throwing, replaces the real cloud failure.
     */
    static boolean isNotFound(Exception ex) {
        return (ex instanceof BlobStorageException bse) && bse.getStatusCode() == HttpURLConnection.HTTP_NOT_FOUND;
    }

    private static ConnectionClientPair<BlobServiceClient> buildSyncClient(AzBlobStorageClientConfig config) {
        ConnectionClientPair<BlobServiceClientBuilder> clientBuilder = getBlobServiceClient(config, false);
        return ConnectionClientPair.of(clientBuilder.client().buildClient(), clientBuilder.connectionProvider());
    }

    private static ConnectionClientPair<BlobServiceAsyncClient> buildAsyncClient(AzBlobStorageClientConfig config) {
        ConnectionClientPair<BlobServiceClientBuilder> clientBuilder = getBlobServiceClient(config, true);
        return ConnectionClientPair.of(clientBuilder.client().buildAsyncClient(), clientBuilder.connectionProvider());
    }

    private static ConnectionClientPair<BlobServiceClientBuilder> getBlobServiceClient(AzBlobStorageClientConfig config,
            boolean async) {
        BlobServiceClientBuilder blobServiceClientBuilder = new BlobServiceClientBuilder();
        blobServiceClientBuilder.endpoint(getEndpoint(config));
        blobServiceClientBuilder.httpLogOptions(AzureConstants.HTTP_LOG_OPTIONS);
        if (IS_AZURITE_EMULATOR) {
            AzureUtils.fixupForAzuriteEmulator(blobServiceClientBuilder);
        }
        configCredentialsToAzClient(blobServiceClientBuilder, config);
        blobServiceClientBuilder.addPolicy(AzRequestMetricsPolicy.INSTANCE);
        blobServiceClientBuilder.addPolicy(new AzTrafficPolicy(ObjectStoreTraffic.REMOTE_STORAGE));

        ConnectionProvider.Builder builder = ConnectionProvider.builder("azblob-client-" + (async ? "async" : "sync"))
                .maxConnections(config.getRequestsMaxHttpConnections())
                .pendingAcquireMaxCount(config.getRequestsMaxPendingHttpConnections());
        if (config.getMaxIdleSeconds() > 0) {
            builder.maxIdleTime(Duration.ofSeconds(config.getMaxIdleSeconds()));
        }
        if (config.getMaxLifetimeSeconds() > 0) {
            builder.maxLifeTime(Duration.ofSeconds(config.getMaxLifetimeSeconds()));
        }
        if (config.getRequestsHttpConnectionAcquireTimeout() > 0) {
            builder.pendingAcquireTimeout(Duration.ofSeconds(config.getRequestsHttpConnectionAcquireTimeout()));
        }
        ConnectionProvider connectionProvider = builder.build();

        HttpClient httpClient = HttpClient.create(connectionProvider);
        if (config.isStorageDisableSSLVerify()) {
            httpClient = disableSslVerify(httpClient);
        }
        blobServiceClientBuilder.httpClient(new NettyAsyncHttpClientBuilder(httpClient).build());

        return ConnectionClientPair.of(blobServiceClientBuilder, connectionProvider);
    }

    private static void configCredentialsToAzClient(BlobServiceClientBuilder builder,
            AzBlobStorageClientConfig config) {
        String storageAccount = System.getenv(AzureUtils.AZURE_STORAGE_ACCOUNT);
        String storageKey = System.getenv(AzureUtils.AZURE_STORAGE_KEY);

        if (storageAccount != null && storageKey != null) {
            builder.credential(new StorageSharedKeyCredential(storageAccount, storageKey));
        } else {
            builder.credential(config.createCredentialsProvider());
        }
    }

    private static String getEndpoint(AzBlobStorageClientConfig config) {
        return config.getEndpoint() + "/" + config.getContainer();
    }

    /**
     * Simple generic container that associates a client object with its ConnectionProvider.
     */
    private record ConnectionClientPair<T>(
    T client, ConnectionProvider connectionProvider)
    {

    public static <T> ConnectionClientPair<T> of(T client, ConnectionProvider connectionProvider) {
        return new ConnectionClientPair<>(client, connectionProvider);
    }
}}
