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
package org.apache.asterix.external.util.aws;

import static org.apache.asterix.common.exceptions.ErrorCode.PARAM_NOT_ALLOWED_IF_PARAM_IS_PRESENT;
import static org.apache.asterix.common.exceptions.ErrorCode.REQUIRED_PARAM_IF_PARAM_IS_PRESENT;
import static org.apache.asterix.external.util.ExternalDataConstants.CERTIFICATES_FIELD_NAME;
import static org.apache.asterix.external.util.ExternalDataUtils.getDisableSslVerify;
import static org.apache.asterix.external.util.ExternalDataUtils.getFirstProvided;
import static org.apache.asterix.external.util.ExternalDataUtils.isAuthFlagSet;
import static org.apache.asterix.external.util.ExternalDataUtils.validateAndGetBooleanProperty;
import static org.apache.asterix.external.util.aws.AwsConstants.ACCESS_KEY_ID_FIELD_NAME;
import static org.apache.asterix.external.util.aws.AwsConstants.CROSS_REGION_FIELD_NAME;
import static org.apache.asterix.external.util.aws.AwsConstants.ERROR_EXPIRED_TOKEN;
import static org.apache.asterix.external.util.aws.AwsConstants.EXTERNAL_ID_FIELD_NAME;
import static org.apache.asterix.external.util.aws.AwsConstants.INSTANCE_PROFILE_FIELD_NAME;
import static org.apache.asterix.external.util.aws.AwsConstants.REGION_FIELD_NAME;
import static org.apache.asterix.external.util.aws.AwsConstants.ROLE_ARN_FIELD_NAME;
import static org.apache.asterix.external.util.aws.AwsConstants.SECRET_ACCESS_KEY_FIELD_NAME;
import static org.apache.asterix.external.util.aws.AwsConstants.SESSION_TOKEN_FIELD_NAME;
import static org.apache.asterix.external.util.aws.s3.S3Constants.PATH_STYLE_ADDRESSING_FIELD_NAME;
import static org.apache.hyracks.api.util.ExceptionUtils.getMessageOrToString;

import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import javax.net.ssl.TrustManager;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.config.ExternalProperties;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.external.AwsAssumeRoleFailureReason;
import org.apache.asterix.common.external.IExternalStatsTracker;
import org.apache.asterix.external.util.TlsUtils;
import org.apache.hyracks.api.util.CleanupUtils;
import org.apache.hyracks.util.LogRedactionUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.InstanceProfileCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.AwsClient;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.SdkClient;
import software.amazon.awssdk.core.SdkRequest;
import software.amazon.awssdk.core.SdkResponse;
import software.amazon.awssdk.core.client.builder.SdkClientBuilder;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpConfigurationOption;
import software.amazon.awssdk.http.TlsTrustManagersProvider;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.StsClientBuilder;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.utils.AttributeMap;

public class AwsUtils {

    private static final class StaticTrustManagersProvider implements TlsTrustManagersProvider {
        private final TrustManager[] trustManagers;

        private StaticTrustManagersProvider(TrustManager[] trustManagers) {
            this.trustManagers = trustManagers;
        }

        @Override
        public TrustManager[] trustManagers() {
            return trustManagers;
        }
    }

    private static final Logger LOGGER = LogManager.getLogger();
    // STS error codes, from its AssumeRole and common error references
    private static final Set<String> ACCESS_DENIED_CODES =
            Set.of("AccessDenied", "AccessDeniedException", "NotAuthorized");
    private static final Set<String> INVALID_CREDENTIALS_CODES =
            Set.of("InvalidClientTokenId", "UnrecognizedClientException", "SignatureDoesNotMatch",
                    "IncompleteSignature", "MissingAuthenticationToken");
    private static final Set<String> EXPIRED_CODES =
            Set.of(ERROR_EXPIRED_TOKEN, "ExpiredTokenException", "RequestExpired");
    private static final Set<String> INVALID_REQUEST_CODES = Set.of("ValidationError", "InvalidParameterValue",
            "InvalidParameterCombination", "InvalidQueryParameter", "MalformedQueryString", "MissingAction",
            "MissingParameter", "MalformedPolicyDocument", "PackedPolicyTooLarge");
    private static final Set<String> REGION_DISABLED_CODES = Set.of("RegionDisabled", "RegionDisabledException");
    private static final Set<String> UNAVAILABLE_CODES = Set.of("InternalFailure", "ServiceUnavailable");
    private static final ExecutionInterceptor ASSUME_ROLE_INTERCEPTOR;

    static {
        ASSUME_ROLE_INTERCEPTOR = new ExecutionInterceptor() {
            @Override
            public void afterExecution(Context.AfterExecution context, ExecutionAttributes executionAttributes) {
                SdkRequest req = context.request();
                SdkResponse resp = context.response();
                if (req instanceof AssumeRoleRequest assumeReq && resp instanceof AssumeRoleResponse assumeResp) {
                    LOGGER.debug("STS refresh success [Role={}, Session={}, Expiry={}]",
                            assumeReq.roleArn(),
                            assumeReq.roleSessionName(),
                            assumeResp.credentials().expiration());
                }
                ExecutionInterceptor.super.afterExecution(context, executionAttributes);
            }
        };
    }

    public enum AuthenticationType {
        ANONYMOUS,
        ARN_ASSUME_ROLE,
        INSTANCE_PROFILE,
        ACCESS_KEYS,
        BAD_AUTHENTICATION
    }

    private AwsUtils() {
        throw new AssertionError("do not instantiate");
    }

    public static AwsCredentialsProvider buildCredentialsProvider(IApplicationContext appCtx,
            Map<String, String> configuration, CloseableAwsClients awsClients) throws CompilationException {
        AuthenticationType authenticationType = getAuthenticationType(configuration);
        switch (authenticationType) {
            case ANONYMOUS:
                return AnonymousCredentialsProvider.create();
            case ARN_ASSUME_ROLE:
                return getTrustAccountCredentials(appCtx, configuration, awsClients);
            case INSTANCE_PROFILE:
                return getInstanceProfileCredentials(configuration);
            case ACCESS_KEYS:
                return getAccessKeyCredentials(configuration);
            default:
                // missing required creds, report correct error message
                String externalId = configuration.get(EXTERNAL_ID_FIELD_NAME);
                if (externalId != null) {
                    throw new CompilationException(REQUIRED_PARAM_IF_PARAM_IS_PRESENT, ROLE_ARN_FIELD_NAME,
                            EXTERNAL_ID_FIELD_NAME);
                } else {
                    throw new CompilationException(REQUIRED_PARAM_IF_PARAM_IS_PRESENT, ACCESS_KEY_ID_FIELD_NAME,
                            SESSION_TOKEN_FIELD_NAME);
                }
        }
    }

    public static Region getRegion(String regionId) {
        return Region.of(regionId);
    }

    public static AuthenticationType getAuthenticationType(Map<String, String> configuration)
            throws CompilationException {
        return getAuthenticationType(configuration, false);
    }

    public static AuthenticationType getAuthenticationType(Map<String, String> configuration,
            boolean credentialsToAssumeRole) throws CompilationException {
        String roleArn = configuration.get(ROLE_ARN_FIELD_NAME);
        boolean instanceProfile = isAuthFlagSet(configuration, INSTANCE_PROFILE_FIELD_NAME);
        String accessKeyId = configuration.get(ACCESS_KEY_ID_FIELD_NAME);
        String secretAccessKey = configuration.get(SECRET_ACCESS_KEY_FIELD_NAME);

        if (noAuth(configuration)) {
            return AuthenticationType.ANONYMOUS;
        } else if (roleArn != null && !credentialsToAssumeRole) {
            return AuthenticationType.ARN_ASSUME_ROLE;
        } else if (instanceProfile) {
            return AuthenticationType.INSTANCE_PROFILE;
        } else if (accessKeyId != null || secretAccessKey != null) {
            return AuthenticationType.ACCESS_KEYS;
        } else {
            return AuthenticationType.BAD_AUTHENTICATION;
        }
    }

    public static boolean getCrossRegion(Map<String, String> configuration) throws CompilationException {
        String crossRegionString = configuration.get(CROSS_REGION_FIELD_NAME);
        return validateAndGetBooleanProperty(CROSS_REGION_FIELD_NAME, crossRegionString);
    }

    public static boolean getPathStyleAddressing(Map<String, String> configuration) throws CompilationException {
        String pathStyleAccessString = configuration.get(PATH_STYLE_ADDRESSING_FIELD_NAME);
        return validateAndGetBooleanProperty(PATH_STYLE_ADDRESSING_FIELD_NAME, pathStyleAccessString);
    }

    private static boolean noAuth(Map<String, String> configuration) throws CompilationException {
        return getFirstProvided(configuration, INSTANCE_PROFILE_FIELD_NAME, ROLE_ARN_FIELD_NAME, EXTERNAL_ID_FIELD_NAME,
                ACCESS_KEY_ID_FIELD_NAME, SECRET_ACCESS_KEY_FIELD_NAME, SESSION_TOKEN_FIELD_NAME).isEmpty();
    }

    /**
     * Classifies a failed AssumeRole call into a closed set of reasons
     *
     * @param failure the exception the call failed with
     * @return the reason, {@link AwsAssumeRoleFailureReason#OTHER} if it cannot be classified
     */
    public static AwsAssumeRoleFailureReason getAssumeRoleFailureReason(Throwable failure) {
        boolean clientError = false;
        for (Throwable th = failure; th != null; th = th.getCause()) {
            if (th instanceof SdkServiceException serviceException) {
                return getAssumeRoleFailureReason(serviceException);
            }
            clientError |= th instanceof SdkClientException;
        }
        return clientError ? AwsAssumeRoleFailureReason.CLIENT_ERROR : AwsAssumeRoleFailureReason.OTHER;
    }

    private static AwsAssumeRoleFailureReason getAssumeRoleFailureReason(SdkServiceException ex) {
        if (ex.isThrottlingException()) {
            return AwsAssumeRoleFailureReason.THROTTLED;
        }
        AwsErrorDetails details = ex instanceof AwsServiceException awsEx ? awsEx.awsErrorDetails() : null;
        String code = details == null ? null : details.errorCode();
        if (code != null) {
            if (ACCESS_DENIED_CODES.contains(code)) {
                return AwsAssumeRoleFailureReason.ACCESS_DENIED;
            }
            if (INVALID_CREDENTIALS_CODES.contains(code)) {
                return AwsAssumeRoleFailureReason.INVALID_CREDENTIALS;
            }
            if (EXPIRED_CODES.contains(code)) {
                return AwsAssumeRoleFailureReason.EXPIRED;
            }
            if (INVALID_REQUEST_CODES.contains(code)) {
                return AwsAssumeRoleFailureReason.INVALID_REQUEST;
            }
            if (REGION_DISABLED_CODES.contains(code)) {
                return AwsAssumeRoleFailureReason.REGION_DISABLED;
            }
            if (UNAVAILABLE_CODES.contains(code)) {
                return AwsAssumeRoleFailureReason.UNAVAILABLE;
            }
        }
        return ex.statusCode() >= 500 ? AwsAssumeRoleFailureReason.UNAVAILABLE : AwsAssumeRoleFailureReason.OTHER;
    }

    /**
     * Returns an AssumeRole credentials provider for the role in {@code configuration}. With an application context
     * and the cache on, the provider is shared through {@link AwsCredentialsCache} by every client of the same owner
     * and settings, and {@link #closeClients} releases it; otherwise, the provider is built for this client alone and
     * closed with it.
     *
     * @param appCtx application context, or {@code null}
     * @param configuration configuration
     * @param awsClients the clients the provider is registered with, for {@link #closeClients}
     * @return the AssumeRole credentials provider
     * @throws CompilationException CompilationException
     */
    public static AwsCredentialsProvider getTrustAccountCredentials(IApplicationContext appCtx,
            Map<String, String> configuration, CloseableAwsClients awsClients) throws CompilationException {
        AwsCredentialsProvider credentialsToAssumeRole = getCredentialsToAssumeRole(configuration);
        if (appCtx == null || !AwsCredentialsCache.isEnabled()) {
            AwsCredentialsCache.AssumedRole role = buildAssumedRole(appCtx, configuration, credentialsToAssumeRole);
            awsClients.setStsClient(role.stsClient());
            awsClients.setCredentialsProvider(role.provider());
            return role.provider();
        }
        AwsCredentialsCache.Lease lease = AwsCredentialsCache.acquire(getAssumeRoleCacheKey(appCtx, configuration),
                () -> buildAssumedRole(appCtx, configuration, credentialsToAssumeRole));
        awsClients.setCredentialsLease(lease);
        return lease.provider();
    }

    private static String getAssumeRoleCacheKey(IApplicationContext appCtx, Map<String, String> configuration)
            throws CompilationException {
        IExternalStatsTracker externalStatsTracker = appCtx.getExternalStatsTracker();
        String owner = externalStatsTracker == null ? null : externalStatsTracker.resolveName(configuration);
        ExternalProperties externalProperties = appCtx.getExternalProperties();
        return AwsCredentialsCache.key(owner, configuration.get(ROLE_ARN_FIELD_NAME),
                configuration.get(EXTERNAL_ID_FIELD_NAME), configuration.get(REGION_FIELD_NAME),
                String.valueOf(isAuthFlagSet(configuration, INSTANCE_PROFILE_FIELD_NAME)),
                configuration.get(ACCESS_KEY_ID_FIELD_NAME), configuration.get(SECRET_ACCESS_KEY_FIELD_NAME),
                configuration.get(SESSION_TOKEN_FIELD_NAME),
                String.valueOf(externalProperties.getAwsAssumeRoleDuration()),
                String.valueOf(externalProperties.getAwsAssumeRoleStaleTime()),
                String.valueOf(externalProperties.getAwsAssumeRolePrefetchTime()),
                String.valueOf(externalProperties.getAwsAssumeRoleAsyncRefreshEnabled()));
    }

    private static AwsCredentialsCache.AssumedRole buildAssumedRole(IApplicationContext appCtx,
            Map<String, String> configuration, AwsCredentialsProvider credentialsToAssumeRole) {
        // build sts client used for assuming role
        ClientOverrideConfiguration.Builder clientConfigurationBuilder = ClientOverrideConfiguration.builder();
        clientConfigurationBuilder.addExecutionInterceptor(ASSUME_ROLE_INTERCEPTOR);
        if (appCtx != null) {
            clientConfigurationBuilder.addExecutionInterceptor(new ExecutionInterceptor() {
                @Override
                public void onExecutionFailure(Context.FailedExecution context, ExecutionAttributes executionAttributes) {
                    SdkRequest req = context.request();
                    if (req instanceof AssumeRoleRequest assumeReq) {
                        String roleArn = assumeReq.roleArn();
                        Throwable th = context.exception();
                        AwsAssumeRoleFailureReason reason = getAssumeRoleFailureReason(th);
                        LOGGER.info("encountered issue assuming role ({}), reason {}: {}",
                                LogRedactionUtil.userData(roleArn), reason.label(),
                                LogRedactionUtil.userData(getMessageOrToString(th)));

                        IExternalStatsTracker externalStatsTracker = appCtx.getExternalStatsTracker();
                        String name = externalStatsTracker.resolveName(configuration);
                        externalStatsTracker.incrementAwsAssumeRoleFailure(name, reason);
                    }
                    ExecutionInterceptor.super.onExecutionFailure(context, executionAttributes);
                }
            });
        }
        ClientOverrideConfiguration clientConfiguration = clientConfigurationBuilder.build();

        StsClientBuilder stsClientBuilder = StsClient.builder();
        stsClientBuilder.credentialsProvider(credentialsToAssumeRole);
        stsClientBuilder.region(getRegion(configuration.get(REGION_FIELD_NAME)));
        stsClientBuilder.overrideConfiguration(clientConfiguration);
        return buildAssumedRole(appCtx, configuration, stsClientBuilder.build());
    }

    /**
     * @param stsClient the client the provider assumes the role with; closed if the provider cannot be built
     */
    static AwsCredentialsCache.AssumedRole buildAssumedRole(IApplicationContext appCtx,
            Map<String, String> configuration, StsClient stsClient) {
        try {
            // build refresh role request
            String roleArn = configuration.get(ROLE_ARN_FIELD_NAME);
            String sessionName = UUID.randomUUID().toString();
            LOGGER.debug("Assuming RoleArn ({}) and SessionName ({})", LogRedactionUtil.userData(roleArn), sessionName);
            AssumeRoleRequest.Builder refreshRequestBuilder = AssumeRoleRequest.builder();
            refreshRequestBuilder.roleArn(roleArn);
            refreshRequestBuilder.externalId(configuration.get(EXTERNAL_ID_FIELD_NAME));
            refreshRequestBuilder.roleSessionName(sessionName);
            int duration = AwsConstants.ASSUME_ROLE_DURATION_DEFAULT;
            if (appCtx != null) {
                duration = appCtx.getExternalProperties().getAwsAssumeRoleDuration();
            }
            refreshRequestBuilder.durationSeconds(duration);

            // build credentials provider
            StsAssumeRoleCredentialsProvider.Builder builder = StsAssumeRoleCredentialsProvider.builder();
            builder.refreshRequest(refreshRequestBuilder.build());
            builder.stsClient(stsClient);
            if (appCtx != null) {
                int staleTime = appCtx.getExternalProperties().getAwsAssumeRoleStaleTime();
                int prefetchTime = appCtx.getExternalProperties().getAwsAssumeRolePrefetchTime();
                boolean asyncCredentialsUpdate = appCtx.getExternalProperties().getAwsAssumeRoleAsyncRefreshEnabled();
                builder.staleTime(Duration.ofSeconds(staleTime));
                builder.prefetchTime(Duration.ofSeconds(prefetchTime));
                builder.asyncCredentialUpdateEnabled(asyncCredentialsUpdate);
            }

            return new AwsCredentialsCache.AssumedRole(stsClient, builder.build(), roleArn);
        } catch (Throwable th) {
            stsClient.close();
            throw th;
        }
    }

    private static AwsCredentialsProvider getCredentialsToAssumeRole(Map<String, String> configuration)
            throws CompilationException {
        String accessKeyId = configuration.get(ACCESS_KEY_ID_FIELD_NAME);
        String secretAccessKey = configuration.get(SECRET_ACCESS_KEY_FIELD_NAME);
        if (isAuthFlagSet(configuration, INSTANCE_PROFILE_FIELD_NAME)) {
            return getInstanceProfileCredentials(configuration);
        } else if (accessKeyId != null || secretAccessKey != null) {
            return getAccessKeyCredentials(configuration);
        } else {
            throw new CompilationException(ErrorCode.NO_AWS_VALID_PARAMS_FOUND_FOR_CROSS_ACCOUNT_TRUST_AUTHENTICATION);
        }
    }

    private static AwsCredentialsProvider getInstanceProfileCredentials(Map<String, String> configuration)
            throws CompilationException {
        String notAllowed = getNonNull(configuration, ACCESS_KEY_ID_FIELD_NAME, SECRET_ACCESS_KEY_FIELD_NAME,
                SESSION_TOKEN_FIELD_NAME);
        if (notAllowed != null) {
            throw new CompilationException(PARAM_NOT_ALLOWED_IF_PARAM_IS_PRESENT, notAllowed,
                    INSTANCE_PROFILE_FIELD_NAME);
        }
        // with the cache off, a provider per client, as before the cache
        return AwsCredentialsCache.isEnabled() ? AwsCredentialsCache.instanceProfile()
                : InstanceProfileCredentialsProvider.create();
    }

    private static AwsCredentialsProvider getAccessKeyCredentials(Map<String, String> configuration)
            throws CompilationException {
        String accessKeyId = configuration.get(ACCESS_KEY_ID_FIELD_NAME);
        String secretAccessKey = configuration.get(SECRET_ACCESS_KEY_FIELD_NAME);
        String sessionToken = configuration.get(SESSION_TOKEN_FIELD_NAME);

        if (accessKeyId == null) {
            throw new CompilationException(REQUIRED_PARAM_IF_PARAM_IS_PRESENT, ACCESS_KEY_ID_FIELD_NAME,
                    SECRET_ACCESS_KEY_FIELD_NAME);
        }
        if (secretAccessKey == null) {
            throw new CompilationException(REQUIRED_PARAM_IF_PARAM_IS_PRESENT, SECRET_ACCESS_KEY_FIELD_NAME,
                    ACCESS_KEY_ID_FIELD_NAME);
        }

        // use session token if provided
        if (sessionToken != null) {
            return StaticCredentialsProvider
                    .create(AwsSessionCredentials.create(accessKeyId, secretAccessKey, sessionToken));
        } else {
            return StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKeyId, secretAccessKey));
        }
    }

    public static <B extends SdkClientBuilder<B, C>, C extends SdkClient> void setEndpoint(B builder, String endpoint)
            throws CompilationException {
        // Validate the service endpoint if present
        if (endpoint != null) {
            try {
                URI uri = new URI(endpoint);
                try {
                    builder.endpointOverride(uri);
                } catch (NullPointerException ex) {
                    throw new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR, ex, getMessageOrToString(ex));
                }
            } catch (URISyntaxException ex) {
                throw new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR, ex,
                        String.format("Invalid service endpoint %s", endpoint));
            }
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

    private static SdkHttpClient createHttpClient(String pemCertificates) throws CompilationException {
        TrustManager[] trustManagers = buildTrustManagers(pemCertificates);
        TlsTrustManagersProvider trustManagersProvider = new StaticTrustManagersProvider(trustManagers);
        return ApacheHttpClient.builder().tlsTrustManagersProvider(trustManagersProvider).build();
    }

    private static TrustManager[] buildTrustManagers(String pemCertificates) throws CompilationException {
        try {
            return TlsUtils.buildTrustManagers(pemCertificates, true);
        } catch (Exception e) {
            throw new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR, e, getMessageOrToString(e));
        }
    }

    /**
     * The HTTP client the SSL settings call for: one that trusts every certificate when {@code disableSslVerify} is
     * set, else one that also trusts the given {@code certificates}, else {@code null} for the SDK's default. Shared by
     * the AWS clients (S3, Glue) so they handle SSL alike. The SDK does not close a client handed to a builder, so the
     * caller registers it with {@link CloseableAwsClients#setHttpClient} for {@link #closeClients} to close.
     */
    public static SdkHttpClient buildHttpClient(Map<String, String> configuration) throws CompilationException {
        if (getDisableSslVerify(configuration)) {
            AttributeMap.Builder attributeMapBuilder = AttributeMap.builder();
            attributeMapBuilder.put(SdkHttpConfigurationOption.TRUST_ALL_CERTIFICATES, true);
            return ApacheHttpClient.builder().buildWithDefaults(attributeMapBuilder.build());
        }
        String certificates = configuration.get(CERTIFICATES_FIELD_NAME);
        if (certificates != null && !certificates.isBlank()) {
            return createHttpClient(certificates);
        }
        return null;
    }

    /**
     * Generates a random external ID to be used in cross-account role assumption.
     *
     * @return external id
     */
    public static String generateExternalId() {
        return UUID.randomUUID().toString();
    }

    public static String buildStsUri(String regionId) {
        // hadoop expects the endpoint without scheme, it automatically prepends "https://"
        return "sts." + regionId + ".amazonaws.com";
    }

    public static void closeClients(CloseableAwsClients clients) {
        if (clients == null) {
            return;
        }

        AwsCredentialsProvider credentialsProvider = clients.getCredentialsProvider();
        if (credentialsProvider instanceof StsAssumeRoleCredentialsProvider assumeRoleCredsProvider) {
            CleanupUtils.nonThrowingClose(null, clients.getConsumingClient(), clients.getHttpClient(),
                    clients.getStsClient(), assumeRoleCredsProvider);
        } else {
            CleanupUtils.nonThrowingClose(null, clients.getConsumingClient(), clients.getHttpClient(),
                    clients.getStsClient());
        }
        AwsCredentialsCache.Lease credentialsLease = clients.getCredentialsLease();
        if (credentialsLease != null) {
            credentialsLease.release();
        }
    }

    public static class CloseableAwsClients {
        private AwsClient consumingClient;
        // the SDK does not close an HTTP client handed to a service client's builder, so it is closed here
        private SdkHttpClient httpClient;
        private StsClient stsClient;
        private AwsCredentialsProvider credentialsProvider;
        // a hold on shared credentials, released rather than closed
        private AwsCredentialsCache.Lease credentialsLease;

        public CloseableAwsClients() {

        }

        public AwsClient getConsumingClient() {
            return consumingClient;
        }

        public SdkHttpClient getHttpClient() {
            return httpClient;
        }

        public StsClient getStsClient() {
            return stsClient;
        }

        public AwsCredentialsProvider getCredentialsProvider() {
            return credentialsProvider;
        }

        public void setConsumingClient(AwsClient consumingClient) {
            this.consumingClient = consumingClient;
        }

        public void setHttpClient(SdkHttpClient httpClient) {
            this.httpClient = httpClient;
        }

        public void setStsClient(StsClient stsClient) {
            this.stsClient = stsClient;
        }

        public void setCredentialsProvider(AwsCredentialsProvider credentialsProvider) {
            this.credentialsProvider = credentialsProvider;
        }

        public AwsCredentialsCache.Lease getCredentialsLease() {
            return credentialsLease;
        }

        public void setCredentialsLease(AwsCredentialsCache.Lease credentialsLease) {
            this.credentialsLease = credentialsLease;
        }
    }
}
