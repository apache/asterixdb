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
package org.apache.asterix.external.util.google;

import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.BLOCK_SIZE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_CONFIG_PREFIX;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_MIN_RANGE_REQUEST_SIZE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_OUTPUT_STREAM_BUFFER_SIZE;
import static com.google.cloud.hadoop.util.HadoopCredentialConfiguration.ENABLE_NULL_CREDENTIAL_SUFFIX;
import static com.google.cloud.hadoop.util.HadoopCredentialConfiguration.ENABLE_SERVICE_ACCOUNTS_SUFFIX;
import static org.apache.asterix.common.exceptions.ErrorCode.EXTERNAL_SOURCE_ERROR;
import static org.apache.asterix.common.exceptions.ErrorCode.PARAM_NOT_ALLOWED_IF_PARAM_IS_PRESENT;
import static org.apache.asterix.external.util.ExternalDataUtils.getDisableSslVerify;
import static org.apache.asterix.external.util.ExternalDataUtils.getFirstProvided;
import static org.apache.asterix.external.util.ExternalDataUtils.getPrefix;
import static org.apache.asterix.external.util.ExternalDataUtils.isAuthFlagSet;
import static org.apache.asterix.external.util.ExternalDataUtils.isDeltaTable;
import static org.apache.asterix.external.util.ExternalDataUtils.validateDeltaTableProperties;
import static org.apache.asterix.external.util.ExternalDataUtils.validateIncludeExclude;
import static org.apache.asterix.external.util.google.GCSConstants.APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME;
import static org.apache.asterix.external.util.google.GCSConstants.ENDPOINT_FIELD_NAME;
import static org.apache.asterix.external.util.google.GCSConstants.HADOOP_AUTH_TYPE;
import static org.apache.asterix.external.util.google.GCSConstants.HADOOP_AUTH_UNAUTHENTICATED;
import static org.apache.asterix.external.util.google.GCSConstants.HADOOP_ENDPOINT;
import static org.apache.asterix.external.util.google.GCSConstants.HADOOP_GCS_PROTOCOL;
import static org.apache.asterix.external.util.google.GCSConstants.IMPERSONATE_SERVICE_ACCOUNT_FIELD_NAME;
import static org.apache.asterix.external.util.google.GCSConstants.JSON_CREDENTIALS_FIELD_NAME;
import static org.apache.asterix.external.util.google.GCSConstants.HadoopAuthServiceAccount.IMPERSONATE_SERVICE_ACCOUNT;
import static org.apache.hyracks.api.util.ExceptionUtils.getMessageOrToString;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.BiPredicate;
import java.util.regex.Matcher;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.external.IExternalFilterEvaluator;
import org.apache.asterix.common.usage.ExternalListingScope;
import org.apache.asterix.external.input.record.reader.abstracts.AbstractExternalInputStreamFactory;
import org.apache.asterix.external.util.ExternalDataConstants;
import org.apache.asterix.external.util.ExternalDataPrefix;
import org.apache.asterix.external.util.ExternalDataUtils;
import org.apache.asterix.external.util.HDFSUtils;
import org.apache.asterix.external.util.iceberg.IcebergUtils;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.api.exceptions.Warning;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.client.util.SslUtils;
import com.google.api.gax.paging.Page;
import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.TransportOptions;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.HttpStorageOptions;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;

public class GCSUtils {
    enum AuthenticationType {
        ANONYMOUS,
        IMPERSONATE_SERVICE_ACCOUNT,
        APPLICATION_DEFAULT_CREDENTIALS,
        SERVICE_ACCOUNT_KEY_JSON_CREDENTIALS,
        BAD_AUTHENTICATION
    }

    private static final ObjectMapper JSON_CREDENTIALS_OBJECT_MAPPER = new ObjectMapper();
    private static final List<String> READ_WRITE_SCOPE_PERMISSION =
            Collections.singletonList("https://www.googleapis.com/auth/devstorage.read_write");
    static {
        JSON_CREDENTIALS_OBJECT_MAPPER.configure(JsonReadFeature.ALLOW_UNESCAPED_CONTROL_CHARS.mappedFeature(), true);
    }

    private GCSUtils() {
        throw new AssertionError("do not instantiate");
    }

    public static Storage buildClient(IApplicationContext appCtx, Map<String, String> configuration)
            throws CompilationException {
        return buildClient(appCtx, configuration, null);
    }

    /**
     * Builds the client using the provided configuration
     *
     * @param appCtx application context
     * @param configuration properties
     * @param scopes scopes
     * @return Storage client
     * @throws CompilationException CompilationException
     */
    public static Storage buildClient(IApplicationContext appCtx, Map<String, String> configuration,
            List<String> scopes) throws CompilationException {
        String endpoint = configuration.get(ENDPOINT_FIELD_NAME);
        boolean disableSslVerify = getDisableSslVerify(configuration);

        Credentials credentials = buildCredentials(appCtx, configuration, scopes);
        StorageOptions.Builder builder = StorageOptions.newBuilder();
        builder.setCredentials(credentials);
        if (disableSslVerify) {
            disableSslVerify(builder);
        }

        if (endpoint != null) {
            builder.setHost(endpoint);
        }

        return builder.build().getService();
    }

    // public for our copy of Iceberg's PrefixedStorage, which applies it to the Iceberg FileIO's Storage client
    public static void disableSslVerify(StorageOptions.Builder builder) {
        try {
            NetHttpTransport.Builder httpTransportBuilder = new NetHttpTransport.Builder();
            httpTransportBuilder.doNotValidateCertificate();
            httpTransportBuilder.setHostnameVerifier(SslUtils.trustAllHostnameVerifier());
            HttpTransport httpTransport = httpTransportBuilder.build();

            HttpTransportOptions.Builder transportOptionsBuilder =
                    HttpStorageOptions.defaults().getDefaultTransportOptions().toBuilder();
            transportOptionsBuilder.setHttpTransportFactory(() -> httpTransport);
            TransportOptions transportOptions = transportOptionsBuilder.build();
            builder.setTransportOptions(transportOptions);
        } catch (Exception e) {
            throw new RuntimeException("Failed to disable SSL verification", e);
        }
    }

    public static Credentials buildCredentials(IApplicationContext appCtx, Map<String, String> configuration, List<String> scopes) throws CompilationException {
        AuthenticationType authenticationType = getAuthenticationType(configuration);
        return switch (authenticationType) {
            case ANONYMOUS -> NoCredentials.getInstance();
            case IMPERSONATE_SERVICE_ACCOUNT -> getImpersonatedServiceAccountCredentials(appCtx, configuration, scopes);
            case APPLICATION_DEFAULT_CREDENTIALS -> getApplicationDefaultCredentials(configuration, scopes);
            case SERVICE_ACCOUNT_KEY_JSON_CREDENTIALS -> getServiceAccountKeyCredentials(configuration, scopes);
            case BAD_AUTHENTICATION -> throw new CompilationException(ErrorCode.NO_VALID_AUTHENTICATION_PARAMS_PROVIDED);
        };
    }

    private static AuthenticationType getAuthenticationType(Map<String, String> configuration)
            throws CompilationException {
        String impersonateServiceAccount = configuration.get(IMPERSONATE_SERVICE_ACCOUNT_FIELD_NAME);
        boolean applicationDefaultCredentials =
                isAuthFlagSet(configuration, APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME);
        String jsonCredentials = configuration.get(JSON_CREDENTIALS_FIELD_NAME);

        if (noAuth(configuration)) {
            return AuthenticationType.ANONYMOUS;
        } else if (impersonateServiceAccount != null) {
            return AuthenticationType.IMPERSONATE_SERVICE_ACCOUNT;
        } else if (applicationDefaultCredentials) {
            return AuthenticationType.APPLICATION_DEFAULT_CREDENTIALS;
        } else if (jsonCredentials != null) {
            return AuthenticationType.SERVICE_ACCOUNT_KEY_JSON_CREDENTIALS;
        } else {
            return AuthenticationType.BAD_AUTHENTICATION;
        }
    }

    private static boolean noAuth(Map<String, String> configuration) throws CompilationException {
        return getFirstProvided(configuration, APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME, JSON_CREDENTIALS_FIELD_NAME,
                IMPERSONATE_SERVICE_ACCOUNT_FIELD_NAME).isEmpty();
    }

    /**
     * Returns the cached credentials if valid, otherwise, generates new credentials
     *
     * @param appCtx application context
     * @param configuration configuration
     * @param scopes scopes
     * @return returns the cached credentials if valid, otherwise, generates new credentials
     * @throws CompilationException CompilationException
     */
    private static GoogleCredentials getImpersonatedServiceAccountCredentials(IApplicationContext appCtx,
            Map<String, String> configuration, List<String> scopes) throws CompilationException {
        GoogleCredentials sourceCredentials = getCredentialsToImpersonateServiceAccount(configuration, scopes);
        String impersonateServiceAccount = configuration.get(IMPERSONATE_SERVICE_ACCOUNT_FIELD_NAME);
        int duration = GCSConstants.IMPERSONATE_SERVICE_ACCOUNT_DURATION_DEFAULT;
        if (appCtx != null) {
            duration = appCtx.getExternalProperties().getGcpImpersonateServiceAccountDuration();
        }

        // Create impersonated credentials
        GoogleCredentials credentials = ImpersonatedCredentials.create(sourceCredentials, impersonateServiceAccount,
                null, READ_WRITE_SCOPE_PERMISSION, duration);
        if (scopes != null && !scopes.isEmpty()) {
            credentials = credentials.createScoped(scopes);
        }
        return credentials;
    }

    private static GoogleCredentials getCredentialsToImpersonateServiceAccount(Map<String, String> configuration,
            List<String> scopes) throws CompilationException {
        String jsonCredentials = configuration.get(JSON_CREDENTIALS_FIELD_NAME);

        if (isAuthFlagSet(configuration, APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME)) {
            return getApplicationDefaultCredentials(configuration, scopes);
        } else if (jsonCredentials != null) {
            return getServiceAccountKeyCredentials(configuration, scopes);
        } else {
            throw new CompilationException(
                    ErrorCode.NO_VALID_AUTHENTICATION_PARAMS_PROVIDED_TO_IMPERSONATE_SERVICE_ACCOUNT);
        }
    }

    private static GoogleCredentials getApplicationDefaultCredentials(Map<String, String> configuration,
            List<String> scopes) throws CompilationException {
        try {
            String notAllowed = getNonNull(configuration, JSON_CREDENTIALS_FIELD_NAME);
            if (notAllowed != null) {
                throw new CompilationException(PARAM_NOT_ALLOWED_IF_PARAM_IS_PRESENT, notAllowed,
                        APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME);
            }

            GoogleCredentials credentials = GoogleCredentials.getApplicationDefault();
            if (scopes != null && !scopes.isEmpty()) {
                credentials = credentials.createScoped(scopes);
            }
            return credentials;
        } catch (Exception ex) {
            throw CompilationException.create(EXTERNAL_SOURCE_ERROR, ex, getMessageOrToString(ex));
        }
    }

    private static GoogleCredentials getServiceAccountKeyCredentials(Map<String, String> configuration,
            List<String> scopes) throws CompilationException {
        String jsonCredentials = configuration.get(JSON_CREDENTIALS_FIELD_NAME);
        try (InputStream credentialsStream = new ByteArrayInputStream(jsonCredentials.getBytes())) {
            GoogleCredentials credentials = GoogleCredentials.fromStream(credentialsStream);
            if (scopes != null && !scopes.isEmpty()) {
                credentials = credentials.createScoped(scopes);
            }
            return credentials;
        } catch (IOException ex) {
            throw CompilationException.create(EXTERNAL_SOURCE_ERROR, ex, getMessageOrToString(ex));
        } catch (Exception ex) {
            throw CompilationException.create(EXTERNAL_SOURCE_ERROR, ex,
                    "Encountered an issue while processing the JSON credentials. Please ensure the provided credentials are valid.");
        }
    }

    public static void configureHdfsJobConf(JobConf jobConf, Map<String, String> configuration)
            throws AlgebricksException {
        configureHdfsJobConf(jobConf, configuration, 0);
    }

    /**
     * Builds the client using the provided configuration
     *
     * @param configuration      properties
     * @param numberOfPartitions number of partitions
     */
    public static void configureHdfsJobConf(JobConf jobConf, Map<String, String> configuration, int numberOfPartitions)
            throws AlgebricksException {
        setHadoopCredentials(jobConf, configuration);

        pinGcsConnector(jobConf);

        // set endpoint if provided, default is https://storage.googleapis.com/
        String endpoint = configuration.get(ENDPOINT_FIELD_NAME);
        if (endpoint != null) {
            jobConf.set(HADOOP_ENDPOINT, endpoint);
        }

        // disable caching FileSystem
        HDFSUtils.disableHadoopFileSystemCache(jobConf, HADOOP_GCS_PROTOCOL);

        // TODO(htowaileb): make configurable, in case we hit rate limits then we can reduce it, default is 15
        if (numberOfPartitions != 0) {
            jobConf.set(GCSConstants.MAX_BATCH_THREADS, String.valueOf(numberOfPartitions));
        }

        // recommended to be disabled by GCP hadoop team
        jobConf.set(GCSConstants.HADOOP_SUPPORT_COMPRESSED, ExternalDataConstants.FALSE);
    }

    /**
     * Hadoop 3.5 ships its own gs:// connector (hadoop-gcp) and makes it the default through core-default.xml: it names
     * that connector's classes in fs.gs.impl, and adds byte-size defaults ("64m") under fs.gs.* keys that the bundled
     * gcs-connector also reads, but parses as plain numbers. Pin the gcs-connector's classes and its own defaults for
     * those keys, which is what an unset key resolved to before Hadoop 3.5.
     */
    private static void pinGcsConnector(JobConf jobConf) {
        jobConf.set(GCSConstants.HADOOP_FS_IMPL, GoogleHadoopFileSystem.class.getName());
        jobConf.set(GCSConstants.HADOOP_ABSTRACT_FS_IMPL, GoogleHadoopFS.class.getName());
        jobConf.setLong(BLOCK_SIZE.getKey(), BLOCK_SIZE.getDefault());
        jobConf.setLong(GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey(), GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getDefault());
        jobConf.setInt(GCS_INPUT_STREAM_MIN_RANGE_REQUEST_SIZE.getKey(),
                GCS_INPUT_STREAM_MIN_RANGE_REQUEST_SIZE.getDefault());
        jobConf.setInt(GCS_OUTPUT_STREAM_BUFFER_SIZE.getKey(), GCS_OUTPUT_STREAM_BUFFER_SIZE.getDefault());
    }

    /**
     * Sets the credentials provider type and the credentials to hadoop based on the provided configuration
     *
     * @param jobConf hadoop job config
     * @param configuration external details configuration
     * @throws CompilationException CompilationException
     */
    private static void setHadoopCredentials(JobConf jobConf, Map<String, String> configuration)
            throws CompilationException {
        AuthenticationType authenticationType = getAuthenticationType(configuration);
        switch (authenticationType) {
            case ANONYMOUS:
                jobConf.set(HADOOP_AUTH_TYPE, HADOOP_AUTH_UNAUTHENTICATED);
                // the bundled gcs-connector does not read fs.gs.auth.type; without these it falls back to the
                // compute engine metadata server, which only answers on a GCE VM
                jobConf.setBoolean(GCS_CONFIG_PREFIX + ENABLE_SERVICE_ACCOUNTS_SUFFIX.getKey(), false);
                jobConf.setBoolean(GCS_CONFIG_PREFIX + ENABLE_NULL_CREDENTIAL_SUFFIX.getKey(), true);
                break;
            case IMPERSONATE_SERVICE_ACCOUNT:
                String impersonateServiceAccount = configuration.get(IMPERSONATE_SERVICE_ACCOUNT_FIELD_NAME);
                jobConf.set(IMPERSONATE_SERVICE_ACCOUNT, impersonateServiceAccount);
                setJsonCredentials(jobConf, configuration);
                break;
            case SERVICE_ACCOUNT_KEY_JSON_CREDENTIALS:
                setJsonCredentials(jobConf, configuration);
                break;
            case BAD_AUTHENTICATION:
                throw new CompilationException(ErrorCode.NO_VALID_AUTHENTICATION_PARAMS_PROVIDED);
        }
    }

    /**
     * Sets the Json credentials to hadoop job configuration
     * Note:
     * Setting these values instead of HADOOP_AUTH_SERVICE_ACCOUNT_JSON_KEY_FILE_PATH is supported
     * in com.google.cloud.bigdataoss:util-hadoop only up to version hadoop3-2.2.x and is removed in
     * version 3.x.y, which also removed support for hadoop-2
     *
     * @param jobConf hadoop job config
     * @param configuration external details configuration
     * @throws CompilationException CompilationException
     */
    private static void setJsonCredentials(JobConf jobConf, Map<String, String> configuration)
            throws CompilationException {
        try {
            String jsonCredentials = configuration.get(JSON_CREDENTIALS_FIELD_NAME);
            JsonNode jsonCreds = JSON_CREDENTIALS_OBJECT_MAPPER.readTree(jsonCredentials);
            jobConf.set(GCSConstants.HadoopAuthServiceAccount.PRIVATE_KEY_ID,
                    jsonCreds.get(GCSConstants.JsonCredentials.PRIVATE_KEY_ID).asText());
            jobConf.set(GCSConstants.HadoopAuthServiceAccount.PRIVATE_KEY,
                    jsonCreds.get(GCSConstants.JsonCredentials.PRIVATE_KEY).asText());
            jobConf.set(GCSConstants.HadoopAuthServiceAccount.CLIENT_EMAIL,
                    jsonCreds.get(GCSConstants.JsonCredentials.CLIENT_EMAIL).asText());
        } catch (JsonProcessingException e) {
            throw CompilationException.create(EXTERNAL_SOURCE_ERROR, e, "Unable to parse Json Credentials",
                    getMessageOrToString(e));
        }
    }

    private static String getNonNull(Map<String, String> configuration, String... fieldNames) {
        for (String fieldName : fieldNames) {
            if (configuration.get(fieldName) != null) {
                return fieldName;
            }
        }
        return null;
    }

    /**
     * Validate external dataset properties
     *
     * @param appCtx application context
     * @param configuration properties
     * @param srcLoc source location
     * @param collector warning collector
     * @throws CompilationException Compilation exception
     */
    public static void validateProperties(IApplicationContext appCtx, Map<String, String> configuration,
            SourceLocation srcLoc, IWarningCollector collector) throws CompilationException {
        if (isDeltaTable(configuration)) {
            validateDeltaTableProperties(configuration);
        }
        // check if the format property is present
        else if (configuration.get(ExternalDataConstants.KEY_FORMAT) == null) {
            throw new CompilationException(ErrorCode.PARAMETERS_REQUIRED, srcLoc, ExternalDataConstants.KEY_FORMAT);
        }

        // container is not needed for iceberg tables, skip validation
        if (IcebergUtils.isIcebergTable(configuration)) {
            return;
        }

        validateIncludeExclude(configuration);
        try {
            new ExternalDataPrefix(configuration);
        } catch (AlgebricksException ex) {
            throw new CompilationException(ErrorCode.FAILED_TO_CALCULATE_COMPUTED_FIELDS, ex);
        }

        String container = configuration.get(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME);

        try (Storage storage = buildClient(appCtx, configuration)) {
            Storage.BlobListOption limitOption = Storage.BlobListOption.pageSize(1);
            Storage.BlobListOption prefixOption = Storage.BlobListOption.prefix(getPrefix(configuration));
            Page<Blob> items = storage.list(container, limitOption, prefixOption);

            if (!items.iterateAll().iterator().hasNext() && collector.shouldWarn()) {
                Warning warning = Warning.of(srcLoc, ErrorCode.EXTERNAL_SOURCE_CONFIGURATION_RETURNED_NO_FILES);
                collector.warn(warning);
            }
        } catch (Exception ex) {
            throw new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR, ex, getMessageOrToString(ex));
        }
    }

    public static List<Blob> listItems(IApplicationContext appCtx, Map<String, String> configuration,
            AbstractExternalInputStreamFactory.IncludeExcludeMatcher includeExcludeMatcher,
            IWarningCollector warningCollector, ExternalDataPrefix externalDataPrefix,
            IExternalFilterEvaluator evaluator) throws CompilationException, HyracksDataException {
        // Prepare to retrieve the objects
        List<Blob> filesOnly = new ArrayList<>();
        String container = configuration.get(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME);
        Storage.BlobListOption options = Storage.BlobListOption.prefix(ExternalDataUtils.getPrefix(configuration));
        Page<Blob> items;

        try (Storage gcs = buildClient(appCtx, configuration)) {
            items = gcs.list(container, options);
        } catch (Exception ex) {
            throw new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR, ex, getMessageOrToString(ex));
        }

        // Collect the paths to files only
        collectAndFilterFiles(items, includeExcludeMatcher.getPredicate(), includeExcludeMatcher.getMatchersList(),
                filesOnly, externalDataPrefix, evaluator, warningCollector);

        // Warn if no files are returned
        if (filesOnly.isEmpty() && warningCollector.shouldWarn()) {
            Warning warning = Warning.of(null, ErrorCode.EXTERNAL_SOURCE_CONFIGURATION_RETURNED_NO_FILES);
            warningCollector.warn(warning);
        }

        return filesOnly;
    }

    /**
     * Excludes paths ending with "/" as that's a directory indicator, we need to return the files only
     *
     * @param items List of returned objects
     */
    private static void collectAndFilterFiles(Page<Blob> items, BiPredicate<List<Matcher>, String> predicate,
            List<Matcher> matchers, List<Blob> filesOnly, ExternalDataPrefix externalDataPrefix,
            IExternalFilterEvaluator evaluator, IWarningCollector warningCollector) throws HyracksDataException {
        // page by page, as iterateAll() would, so that each request is counted
        for (Page<Blob> page = items; page != null; page = page.getNextPage()) {
            ExternalListingScope.listRequest();
            long listed = 0;
            for (Blob item : page.getValues()) {
                listed++;
                if (ExternalDataUtils.evaluate(item.getName(), predicate, matchers, externalDataPrefix, evaluator,
                        warningCollector)) {
                    filesOnly.add(item);
                }
            }
            ExternalListingScope.listed(listed);
        }
    }

    public static String getPath(Map<String, String> configuration) {
        return GCSConstants.HADOOP_GCS_PROTOCOL + "://"
                + configuration.get(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME) + '/'
                + configuration.get(ExternalDataConstants.DEFINITION_FIELD_NAME);
    }
}
