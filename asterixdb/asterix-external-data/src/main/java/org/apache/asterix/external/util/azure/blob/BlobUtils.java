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
package org.apache.asterix.external.util.azure.blob;

import static org.apache.asterix.common.exceptions.ErrorCode.PARAMETERS_REQUIRED;
import static org.apache.asterix.common.exceptions.ErrorCode.PARAM_NOT_ALLOWED_IF_PARAM_IS_PRESENT;
import static org.apache.asterix.common.exceptions.ErrorCode.REQUIRED_PARAM_IF_PARAM_IS_PRESENT;
import static org.apache.asterix.external.util.ExternalDataUtils.getDisableSslVerify;
import static org.apache.asterix.external.util.ExternalDataUtils.getFirstNotNull;
import static org.apache.asterix.external.util.ExternalDataUtils.getFirstProvided;
import static org.apache.asterix.external.util.ExternalDataUtils.getPrefix;
import static org.apache.asterix.external.util.ExternalDataUtils.isAuthFlagSet;
import static org.apache.asterix.external.util.ExternalDataUtils.isDeltaTable;
import static org.apache.asterix.external.util.ExternalDataUtils.validateIncludeExclude;
import static org.apache.asterix.external.util.azure.AzureConstants.ACCOUNT_KEY_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.ACCOUNT_NAME_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.CLIENT_ID_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.CLIENT_SECRET_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.ENDPOINT_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.MANAGED_IDENTITY_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.SHARED_ACCESS_SIGNATURE_FIELD_NAME;
import static org.apache.asterix.external.util.azure.AzureConstants.TENANT_ID_FIELD_NAME;
import static org.apache.hyracks.api.util.ExceptionUtils.getMessageOrToString;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiPredicate;
import java.util.regex.Matcher;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.external.IExternalFilterEvaluator;
import org.apache.asterix.common.storage.ObjectStoreTraffic;
import org.apache.asterix.common.usage.ExternalListingScope;
import org.apache.asterix.external.input.record.reader.abstracts.AbstractExternalInputStreamFactory;
import org.apache.asterix.external.util.ExternalDataConstants;
import org.apache.asterix.external.util.ExternalDataPrefix;
import org.apache.asterix.external.util.ExternalDataUtils;
import org.apache.asterix.external.util.azure.AzureConstants;
import org.apache.asterix.external.util.azure.AzureUtils;
import org.apache.asterix.external.util.iceberg.IcebergUtils;
import org.apache.asterix.external.util.traffic.AzTrafficPolicy;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.api.exceptions.Warning;

import com.azure.core.credential.AzureSasCredential;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.core.http.rest.PagedIterable;
import com.azure.core.http.rest.PagedResponse;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.identity.ManagedIdentityCredentialBuilder;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceAsyncClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.ListBlobsOptions;
import com.azure.storage.common.StorageSharedKeyCredential;
import com.azure.storage.common.policy.RequestRetryOptions;

import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import reactor.netty.http.client.HttpClient;

public class BlobUtils {

    private BlobUtils() {
        throw new AssertionError("do not instantiate");
    }

    public static BlobServiceClient buildClient(IApplicationContext appCtx, Map<String, String> configuration)
            throws CompilationException {
        return buildClient(BlobServiceClient.class, appCtx, configuration);
    }

    public static BlobServiceAsyncClient buildAsyncClient(IApplicationContext appCtx, Map<String, String> configuration)
            throws CompilationException {
        return buildClient(BlobServiceAsyncClient.class, appCtx, configuration);
    }

    /**
     * Builds the Azure storage account using the provided configuration
     *
     * @param configuration properties
     * @return client
     */
    private static <T> T buildClient(Class<T> type, IApplicationContext appCtx, Map<String, String> configuration)
            throws CompilationException {
        boolean managedIdentity = isAuthFlagSet(configuration, MANAGED_IDENTITY_FIELD_NAME);
        String accountName = configuration.get(ACCOUNT_NAME_FIELD_NAME);
        String accountKey = configuration.get(ACCOUNT_KEY_FIELD_NAME);
        String sharedAccessSignature = configuration.get(SHARED_ACCESS_SIGNATURE_FIELD_NAME);
        String tenantId = configuration.get(TENANT_ID_FIELD_NAME);
        String clientId = configuration.get(CLIENT_ID_FIELD_NAME);
        String clientSecret = configuration.get(CLIENT_SECRET_FIELD_NAME);
        String endpoint = configuration.get(ENDPOINT_FIELD_NAME);
        boolean disableSslVerify = getDisableSslVerify(configuration);

        // Client builder
        BlobServiceClientBuilder builder = new BlobServiceClientBuilder();
        builder.httpLogOptions(AzureConstants.HTTP_LOG_OPTIONS);
        builder.addPolicy(new AzTrafficPolicy(ObjectStoreTraffic.EXTERNAL_STORAGE));

        if (appCtx != null) {
            int timeout = appCtx.getExternalProperties().getAzureRequestTimeout();
            RequestRetryOptions requestRetryOptions = new RequestRetryOptions(null, null, timeout, null, null, null);
            builder.retryOptions(requestRetryOptions);
        }

        // Endpoint is required
        if (endpoint == null) {
            throw new CompilationException(PARAMETERS_REQUIRED, ENDPOINT_FIELD_NAME);
        }
        try {
            builder.endpoint(endpoint);
        } catch (Exception ex) {
            throw new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR, ex, getMessageOrToString(ex));
        }

        if (disableSslVerify) {
            HttpClient httpClient = disableSslVerify(HttpClient.create());
            builder.httpClient(new NettyAsyncHttpClientBuilder(httpClient).build());
        }

        // Shared Key
        if (accountName != null || accountKey != null) {
            if (accountName == null) {
                throw new CompilationException(REQUIRED_PARAM_IF_PARAM_IS_PRESENT, ACCOUNT_NAME_FIELD_NAME,
                        ACCOUNT_KEY_FIELD_NAME);
            }

            if (accountKey == null) {
                throw new CompilationException(REQUIRED_PARAM_IF_PARAM_IS_PRESENT, ACCOUNT_KEY_FIELD_NAME,
                        ACCOUNT_NAME_FIELD_NAME);
            }

            Optional<String> provided = getFirstProvided(configuration, SHARED_ACCESS_SIGNATURE_FIELD_NAME,
                    MANAGED_IDENTITY_FIELD_NAME, CLIENT_ID_FIELD_NAME, CLIENT_SECRET_FIELD_NAME, TENANT_ID_FIELD_NAME);
            if (provided.isPresent()) {
                throw new CompilationException(PARAM_NOT_ALLOWED_IF_PARAM_IS_PRESENT, provided.get(),
                        ACCOUNT_KEY_FIELD_NAME);
            }
            StorageSharedKeyCredential credential = new StorageSharedKeyCredential(accountName, accountKey);
            builder.credential(credential);
        }

        // Shared access signature
        if (sharedAccessSignature != null) {
            Optional<String> provided = getFirstProvided(configuration, MANAGED_IDENTITY_FIELD_NAME,
                    CLIENT_ID_FIELD_NAME, CLIENT_SECRET_FIELD_NAME, TENANT_ID_FIELD_NAME);
            if (provided.isPresent()) {
                throw new CompilationException(PARAM_NOT_ALLOWED_IF_PARAM_IS_PRESENT, provided.get(),
                        SHARED_ACCESS_SIGNATURE_FIELD_NAME);
            }
            AzureSasCredential credential = new AzureSasCredential(sharedAccessSignature);
            builder.credential(credential);
        }

        // Managed Identity auth
        if (managedIdentity) {
            Optional<String> provided = getFirstNotNull(configuration, CLIENT_SECRET_FIELD_NAME, TENANT_ID_FIELD_NAME);
            if (provided.isPresent()) {
                throw new CompilationException(PARAM_NOT_ALLOWED_IF_PARAM_IS_PRESENT, provided.get(),
                        MANAGED_IDENTITY_FIELD_NAME);
            }
            ManagedIdentityCredentialBuilder managedIdentityCredentialBuilder = new ManagedIdentityCredentialBuilder();
            if (clientId != null) {
                managedIdentityCredentialBuilder.clientId(clientId);
            }
            builder.credential(managedIdentityCredentialBuilder.build());
        }

        // Client secret
        if (clientSecret != null) {
            if (clientId == null) {
                throw new CompilationException(REQUIRED_PARAM_IF_PARAM_IS_PRESENT, CLIENT_ID_FIELD_NAME,
                        CLIENT_SECRET_FIELD_NAME);
            }

            // Tenant ID is required
            if (tenantId == null) {
                throw new CompilationException(REQUIRED_PARAM_IF_PARAM_IS_PRESENT, TENANT_ID_FIELD_NAME,
                        CLIENT_ID_FIELD_NAME);
            }

            ClientSecretCredentialBuilder secret = new ClientSecretCredentialBuilder();
            secret.clientId(clientId);
            secret.tenantId(tenantId);
            secret.clientSecret(clientSecret);
            builder.credential(secret.build());
        }

        // If client id is not present, ensure client secret and tenant id are not present
        if (clientId == null) {
            Optional<String> provided = getFirstNotNull(configuration, CLIENT_SECRET_FIELD_NAME, TENANT_ID_FIELD_NAME);
            if (provided.isPresent()) {
                throw new CompilationException(REQUIRED_PARAM_IF_PARAM_IS_PRESENT, CLIENT_ID_FIELD_NAME,
                        provided.get());
            }
        }
        if (AzureUtils.IS_AZURITE_EMULATOR) {
            AzureUtils.fixupForAzuriteEmulator(builder);
        }
        try {
            if (type == BlobServiceClient.class) {
                return type.cast(builder.buildClient());
            } else {
                return type.cast(builder.buildAsyncClient());
            }
        } catch (Exception ex) {
            throw new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR, ex, getMessageOrToString(ex));
        }
    }

    /**
     * Returns a new {@link HttpClient} derived from {@code baseClient} with SSL verification disabled.
     * The caller is responsible for setting the resulting client on the builder via
     * {@code builder.httpClient(new NettyAsyncHttpClientBuilder(result).build())}.
     *
     * @param baseClient the base Reactor Netty {@link HttpClient} to apply SSL disabling on top of
     * @return a new {@link HttpClient} with an insecure trust manager applied
     */
    public static HttpClient disableSslVerify(HttpClient baseClient) {
        try {
            SslContextBuilder sslContextBuilder = SslContextBuilder.forClient();
            sslContextBuilder.trustManager(InsecureTrustManagerFactory.INSTANCE);
            SslContext sslContext = sslContextBuilder.build();
            return baseClient.secure(sslSpec -> sslSpec.sslContext(sslContext));
        } catch (Exception e) {
            throw new RuntimeException("Failed to disable SSL verification", e);
        }
    }

    public static List<BlobItem> listBlobItems(IApplicationContext appCtx, Map<String, String> configuration,
            AbstractExternalInputStreamFactory.IncludeExcludeMatcher includeExcludeMatcher,
            IWarningCollector warningCollector, ExternalDataPrefix externalDataPrefix,
            IExternalFilterEvaluator evaluator) throws CompilationException {
        BlobServiceClient blobServiceClient = buildClient(appCtx, configuration);
        return listBlobItems(blobServiceClient, configuration, includeExcludeMatcher, warningCollector,
                externalDataPrefix, evaluator);
    }

    public static List<BlobItem> listBlobItems(BlobServiceClient blobServiceClient, Map<String, String> configuration,
            AbstractExternalInputStreamFactory.IncludeExcludeMatcher includeExcludeMatcher,
            IWarningCollector warningCollector, ExternalDataPrefix externalDataPrefix,
            IExternalFilterEvaluator evaluator) throws CompilationException {
        String container = configuration.get(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME);
        List<BlobItem> filesOnly = new ArrayList<>();

        try {
            BlobContainerClient blobContainer = blobServiceClient.getBlobContainerClient(container);

            // Get all objects in a container and extract the paths to files
            ListBlobsOptions listBlobsOptions = new ListBlobsOptions();
            listBlobsOptions.setPrefix(getPrefix(configuration));
            PagedIterable<BlobItem> blobItems = blobContainer.listBlobs(listBlobsOptions, null);

            // page by page, as iterating the items would, so that each request is counted
            for (PagedResponse<BlobItem> page : blobItems.iterableByPage()) {
                ExternalListingScope.listRequest();
                ExternalListingScope.listed(page.getValue().size());
                // Collect the paths to files only
                collectAndFilterBlobFiles(page.getValue(), includeExcludeMatcher.getPredicate(),
                        includeExcludeMatcher.getMatchersList(), filesOnly, externalDataPrefix, evaluator,
                        warningCollector);
            }

            // Warn if no files are returned
            if (filesOnly.isEmpty() && warningCollector.shouldWarn()) {
                Warning warning = Warning.of(null, ErrorCode.EXTERNAL_SOURCE_CONFIGURATION_RETURNED_NO_FILES);
                warningCollector.warn(warning);
            }
        } catch (Exception ex) {
            throw new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR, ex, getMessageOrToString(ex));
        }

        return filesOnly;
    }

    /**
     * Collects and filters the files only, and excludes any folders
     *
     * @param items     storage items
     * @param predicate predicate to test with for file filtration
     * @param matchers  include/exclude matchers to test against
     * @param filesOnly List containing the files only (excluding folders)
     */
    private static void collectAndFilterBlobFiles(Iterable<BlobItem> items,
            BiPredicate<List<Matcher>, String> predicate, List<Matcher> matchers, List<BlobItem> filesOnly,
            ExternalDataPrefix externalDataPrefix, IExternalFilterEvaluator evaluator,
            IWarningCollector warningCollector) throws HyracksDataException {
        for (BlobItem item : items) {
            if (ExternalDataUtils.evaluate(item.getName(), predicate, matchers, externalDataPrefix, evaluator,
                    warningCollector)) {
                filesOnly.add(item);
            }
        }
    }

    /**
     * Validate external dataset properties
     *
     * @param configuration properties
     * @throws CompilationException Compilation exception
     */
    public static void validateProperties(Map<String, String> configuration, SourceLocation srcLoc,
            IWarningCollector collector, IApplicationContext appCtx) throws CompilationException {
        if (isDeltaTable(configuration)) {
            throw new CompilationException(ErrorCode.EXTERNAL_COLLECTION_NOT_SUPPORTED, "delta-table",
                    "azure blob storage");
        } else if (configuration.get(ExternalDataConstants.KEY_FORMAT) == null) {
            // check if the format property is present
            throw new CompilationException(ErrorCode.PARAMETERS_REQUIRED, srcLoc, ExternalDataConstants.KEY_FORMAT);
        }

        String container = configuration.get(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME);
        if (IcebergUtils.isIcebergTable(configuration)) {
            return;
        }

        validateIncludeExclude(configuration);
        try {
            // TODO(htowaileb): maybe something better, this will check to ensure type is supported before creation
            new ExternalDataPrefix(configuration);
        } catch (AlgebricksException ex) {
            throw new CompilationException(ErrorCode.FAILED_TO_CALCULATE_COMPUTED_FIELDS, ex);
        }

        // Check if the bucket is present
        BlobServiceClient blobServiceClient;
        try {
            blobServiceClient = buildClient(appCtx, configuration);
            BlobContainerClient blobContainer = blobServiceClient.getBlobContainerClient(container);

            // Get all objects in a container and extract the paths to files
            ListBlobsOptions listBlobsOptions = new ListBlobsOptions();
            listBlobsOptions.setPrefix(getPrefix(configuration));
            Iterable<BlobItem> blobItems = blobContainer.listBlobs(listBlobsOptions, null);

            if (!blobItems.iterator().hasNext() && collector.shouldWarn()) {
                Warning warning = Warning.of(srcLoc, ErrorCode.EXTERNAL_SOURCE_CONFIGURATION_RETURNED_NO_FILES);
                collector.warn(warning);
            }
        } catch (CompilationException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR, ex, getMessageOrToString(ex));
        }
    }

    public static String getEndpointFromClient(Map<String, String> configuration) throws CompilationException {
        BlobServiceClient client = buildClient(null, configuration);
        return AzureUtils.extractEndPoint(client.getAccountUrl());
    }

    public static boolean isBlobAdapter(String type) {
        return type.equalsIgnoreCase(ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_BLOB)
                || type.equalsIgnoreCase(ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_BLOB_ALIAS);
    }
}
