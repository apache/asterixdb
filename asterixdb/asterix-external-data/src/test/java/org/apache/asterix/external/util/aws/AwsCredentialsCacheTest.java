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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.config.ExternalProperties;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.external.AwsAssumeRoleFailureReason;
import org.apache.asterix.common.external.IExternalStatsTracker;
import org.apache.asterix.external.util.aws.AwsUtils.CloseableAwsClients;
import org.apache.asterix.external.util.aws.s3.S3Constants;
import org.apache.asterix.external.util.aws.s3.S3Utils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sts.StsClient;

/**
 * Drives the real AWS SDK credentials providers against local IMDS, STS and S3 servers that count every credential
 * request, to show that clients share credentials instead of each fetching their own.
 */
public class AwsCredentialsCacheTest {

    private static final String IMDS_ENDPOINT_PROPERTY = "aws.ec2MetadataServiceEndpoint";
    private static final String STS_ENDPOINT_PROPERTY = "aws.endpointUrlSts";
    private static final String LINK = "link";
    private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/reader";
    private static final String IMDS_ROLE = "node-role";
    private static final Pattern ACCESS_KEY = Pattern.compile("Credential=([^/]+)/");
    private static final int THREADS = 32;

    private HttpServer imds;
    private HttpServer sts;
    private HttpServer s3;
    private final AtomicInteger imdsFetches = new AtomicInteger();
    private final AtomicInteger assumeRoles = new AtomicInteger();
    private volatile boolean imdsFailing;
    private volatile Duration imdsLifetime = Duration.ofHours(6);
    private volatile int stsFailuresLeft;
    private volatile boolean stsDenying;
    private volatile Duration stsLifetime = Duration.ofHours(1);
    private final List<String> s3AccessKeys = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger s3ExpiredLeft = new AtomicInteger();

    @Before
    public void setUp() throws IOException {
        AwsCredentialsCache.reset();
        imds = server(this::handleImds);
        sts = server(this::handleSts);
        s3 = server(this::handleS3);
        System.setProperty(IMDS_ENDPOINT_PROPERTY, url(imds));
        System.setProperty(STS_ENDPOINT_PROPERTY, url(sts));
    }

    @After
    public void tearDown() {
        AwsCredentialsCache.reset();
        System.clearProperty(IMDS_ENDPOINT_PROPERTY);
        System.clearProperty(STS_ENDPOINT_PROPERTY);
        imds.stop(0);
        sts.stop(0);
        s3.stop(0);
    }

    @Test
    public void testInstanceProfileIsFetchedOnceForConcurrentClients() throws Exception {
        Set<String> keys = resolveConcurrently(AwsCredentialsCacheTest::instanceProfileConfiguration);
        assertEquals(1, imdsFetches.get());
        assertEquals(Collections.singleton("IMDS1"), keys);
    }

    @Test
    public void testInstanceProfileKeepsCredentialsWhenRefreshFails() throws Exception {
        // inside the provider's one-minute stale window, so every later lookup tries to refresh
        imdsLifetime = Duration.ofSeconds(30);
        assertEquals("IMDS1", resolve(instanceProfileConfiguration()).accessKeyId());
        imdsFailing = true;
        // a later client, as a later query or reader would build, still gets the credentials fetched before
        assertEquals("IMDS1", resolve(instanceProfileConfiguration()).accessKeyId());
        assertTrue("the refresh was attempted", imdsFetches.get() > 1);
    }

    @Test
    public void testRoleIsAssumedOnceForConcurrentClientsOfALink() throws Exception {
        Set<String> keys = resolveConcurrently(() -> roleConfiguration(LINK, "secret"));
        assertEquals(1, assumeRoles.get());
        assertEquals(Collections.singleton("ASIA1"), keys);
        assertEquals(1, AwsCredentialsCache.size());
    }

    @Test
    public void testRoleIsReusedAfterTheClientsAreClosed() throws Exception {
        assertEquals("ASIA1", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        assertEquals("ASIA1", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        assertEquals(1, assumeRoles.get());
    }

    @Test
    public void testChangedSecretGetsItsOwnCredentials() throws Exception {
        assertEquals("ASIA1", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        assertEquals("ASIA2", resolve(roleConfiguration(LINK, "rotated")).accessKeyId());
        assertEquals("ASIA1", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        assertEquals(2, assumeRoles.get());
        assertEquals(2, AwsCredentialsCache.size());
    }

    @Test
    public void testLinksDoNotShareCredentials() throws Exception {
        assertEquals("ASIA1", resolve(roleConfiguration("link1", "secret")).accessKeyId());
        assertEquals("ASIA2", resolve(roleConfiguration("link2", "secret")).accessKeyId());
        assertEquals(2, assumeRoles.get());
    }

    @Test
    public void testRoleOverInstanceProfileFetchesEachOnce() throws Exception {
        Set<String> keys = resolveConcurrently(() -> {
            Map<String, String> configuration = instanceProfileConfiguration();
            configuration.put(AwsConstants.ROLE_ARN_FIELD_NAME, ROLE_ARN);
            return configuration;
        });
        assertEquals(Collections.singleton("ASIA1"), keys);
        assertEquals(1, assumeRoles.get());
        assertEquals(1, imdsFetches.get());
    }

    @Test
    public void testIdleEntryIsClosedOnlyWhenNoClientHoldsIt() throws Exception {
        AwsCredentialsCache.setIdleTimeout(Duration.ZERO);
        CloseableAwsClients held = new CloseableAwsClients();
        AwsUtils.buildCredentialsProvider(appCtx(), roleConfiguration(LINK, "secret"), held).resolveCredentials();
        AwsCredentialsCache.evictIdle();
        assertEquals("a held entry stays", 1, AwsCredentialsCache.size());

        AwsUtils.closeClients(held);
        AwsCredentialsCache.evictIdle();
        assertEquals(0, AwsCredentialsCache.size());

        assertEquals("ASIA2", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        assertEquals(2, assumeRoles.get());
    }

    @Test
    public void testClientThatFailsToBuildReleasesItsCredentials() throws Exception {
        AwsCredentialsCache.setIdleTimeout(Duration.ZERO);
        Map<String, String> configuration = roleConfiguration(LINK, "secret");
        // read after the credentials are taken, so the build fails while it holds them
        configuration.put(S3Constants.CHECKSUM_BEHAVIOR_FIELD_NAME, "not-a-behavior");
        assertThrows(CompilationException.class, () -> S3Utils.buildClient(appCtx(), configuration));
        AwsCredentialsCache.evictIdle();
        assertEquals(0, AwsCredentialsCache.size());
    }

    @Test
    public void testProviderThatFailsToBuildClosesItsStsClient() {
        IApplicationContext appCtx = appCtx();
        // the provider refuses a prefetch time under the stale time when it is built, after its sts client is
        when(appCtx.getExternalProperties().getAwsAssumeRolePrefetchTime()).thenReturn(30);
        StsClient stsClient = mock(StsClient.class);
        assertThrows(IllegalArgumentException.class,
                () -> AwsUtils.buildAssumedRole(appCtx, roleConfiguration(LINK, "secret"), stsClient));
        verify(stsClient).close();
    }

    @Test
    public void testRefusedRefreshKeepsTheUnexpiredCredentials() throws Exception {
        // inside the prefetch time, so every lookup refreshes them
        stsLifetime = Duration.ofSeconds(75);
        assertEquals("ASIA1", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        stsDenying = true;
        // the sdk holds the refusal for a few seconds and would fail every client of the link with it
        for (int i = 0; i < 3; i++) {
            assertEquals("ASIA1", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        }
    }

    @Test
    public void testRefusedRefreshFailsOnceTheCredentialsExpire() throws Exception {
        stsLifetime = Duration.ofSeconds(2);
        AwsCredentials first = resolve(roleConfiguration(LINK, "secret"));
        stsDenying = true;
        Thread.sleep(Math.max(0, Duration.between(Instant.now(), first.expirationTime().get()).toMillis()) + 100);
        assertThrows(RuntimeException.class, () -> resolve(roleConfiguration(LINK, "secret")));
    }

    @Test
    public void testFailedAssumeRoleIsNotCached() throws Exception {
        stsFailuresLeft = Integer.MAX_VALUE;
        assertThrows(RuntimeException.class, () -> resolve(roleConfiguration(LINK, "secret")));
        stsFailuresLeft = 0;
        assertEquals("ASIA1", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
    }

    @Test
    public void testExpiredTokenFromS3RefreshesTheSharedCredentials() throws Exception {
        Map<String, String> configuration = roleConfiguration(LINK, "secret");
        configuration.put(AwsConstants.SERVICE_END_POINT_FIELD_NAME, url(s3));
        configuration.put(S3Constants.PATH_STYLE_ADDRESSING_FIELD_NAME, "true");
        s3ExpiredLeft.set(1);
        CloseableAwsClients clients = S3Utils.buildClient(appCtx(), configuration);
        try {
            ((S3Client) clients.getConsumingClient()).listObjectsV2(b -> b.bucket("bucket"));
        } finally {
            AwsUtils.closeClients(clients);
        }
        assertEquals(List.of("ASIA1", "ASIA2"), s3AccessKeys);
        assertEquals(2, assumeRoles.get());
    }

    @Test
    public void testClientsAreNotHandedACloseableSharedProvider() throws Exception {
        CloseableAwsClients clients = new CloseableAwsClients();
        try {
            AwsCredentialsProvider role =
                    AwsUtils.buildCredentialsProvider(appCtx(), roleConfiguration(LINK, "secret"), clients);
            AwsCredentialsProvider instanceProfile =
                    AwsUtils.buildCredentialsProvider(appCtx(), instanceProfileConfiguration(), clients);
            assertFalse(role instanceof AutoCloseable);
            assertFalse(instanceProfile instanceof AutoCloseable);
        } finally {
            AwsUtils.closeClients(clients);
        }
    }

    @Test
    public void testCacheOffFetchesTheInstanceProfilePerClient() throws Exception {
        AwsCredentialsCache.setEnabled(() -> false);
        for (int i = 0; i < 3; i++) {
            assertEquals("IMDS" + (i + 1), resolve(instanceProfileConfiguration()).accessKeyId());
        }
        assertEquals(3, imdsFetches.get());
    }

    @Test
    public void testCacheOffAssumesTheRolePerClientAndClosesItWithTheClient() throws Exception {
        AwsCredentialsCache.setEnabled(() -> false);
        CloseableAwsClients clients = new CloseableAwsClients();
        AwsUtils.buildCredentialsProvider(appCtx(), roleConfiguration(LINK, "secret"), clients).resolveCredentials();
        assertNull("nothing is held in the cache", clients.getCredentialsLease());
        assertNotNull("the client owns its sts client", clients.getStsClient());
        assertTrue("and its provider", clients.getCredentialsProvider() instanceof AutoCloseable);
        AwsUtils.closeClients(clients);

        assertEquals("ASIA2", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        assertEquals(2, assumeRoles.get());
        assertEquals(0, AwsCredentialsCache.size());
    }

    @Test
    public void testCacheCanBeTurnedOffAndOnWithoutARestart() throws Exception {
        AtomicBoolean enabled = new AtomicBoolean(true);
        AwsCredentialsCache.setEnabled(enabled::get);
        assertEquals("ASIA1", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        assertEquals("ASIA1", resolve(roleConfiguration(LINK, "secret")).accessKeyId());

        enabled.set(false);
        assertEquals("ASIA2", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        assertEquals("ASIA3", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        assertEquals("IMDS1", resolve(instanceProfileConfiguration()).accessKeyId());
        assertEquals("IMDS2", resolve(instanceProfileConfiguration()).accessKeyId());

        enabled.set(true);
        // the entry cached before is still there
        assertEquals("ASIA1", resolve(roleConfiguration(LINK, "secret")).accessKeyId());
        assertEquals("IMDS3", resolve(instanceProfileConfiguration()).accessKeyId());
        assertEquals("IMDS3", resolve(instanceProfileConfiguration()).accessKeyId());
        assertEquals(3, assumeRoles.get());
        assertEquals(3, imdsFetches.get());
    }

    @Test
    public void testKeyChangesWithEveryValueAndHidesThem() {
        String key = AwsCredentialsCache.key(LINK, "a", "b", null);
        assertEquals(key, AwsCredentialsCache.key(LINK, "a", "b", null));
        assertNotEquals(key, AwsCredentialsCache.key(LINK, "a", "c", null));
        assertNotEquals(key, AwsCredentialsCache.key(LINK, "a", "b", ""));
        assertNotEquals(key, AwsCredentialsCache.key("other", "a", "b", null));
        assertNotEquals(AwsCredentialsCache.key(LINK, "ab", "c"), AwsCredentialsCache.key(LINK, "a", "bc"));
        assertTrue(key.startsWith(LINK + "#"));
        assertFalse(AwsCredentialsCache.key(LINK, "secret-value").contains("secret-value"));
    }

    private Set<String> resolveConcurrently(ConfigurationSupplier configurations) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(THREADS);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < THREADS; i++) {
                Map<String, String> configuration = configurations.get();
                results.add(executor.submit(() -> {
                    start.await();
                    return resolve(configuration).accessKeyId();
                }));
            }
            start.countDown();
            Set<String> keys = new HashSet<>();
            for (Future<String> result : results) {
                keys.add(result.get(60, TimeUnit.SECONDS));
            }
            return keys;
        } finally {
            executor.shutdownNow();
        }
    }

    private AwsCredentials resolve(Map<String, String> configuration) throws Exception {
        CloseableAwsClients clients = new CloseableAwsClients();
        try {
            return AwsUtils.buildCredentialsProvider(appCtx(), configuration, clients).resolveCredentials();
        } finally {
            AwsUtils.closeClients(clients);
        }
    }

    private static Map<String, String> instanceProfileConfiguration() {
        Map<String, String> configuration = new HashMap<>();
        configuration.put(LINK, LINK);
        configuration.put(AwsConstants.INSTANCE_PROFILE_FIELD_NAME, "true");
        configuration.put(AwsConstants.REGION_FIELD_NAME, "us-east-1");
        return configuration;
    }

    private static Map<String, String> roleConfiguration(String link, String secret) {
        Map<String, String> configuration = new HashMap<>();
        configuration.put(LINK, link);
        configuration.put(AwsConstants.ACCESS_KEY_ID_FIELD_NAME, "AKIAEXAMPLE");
        configuration.put(AwsConstants.SECRET_ACCESS_KEY_FIELD_NAME, secret);
        configuration.put(AwsConstants.ROLE_ARN_FIELD_NAME, ROLE_ARN);
        configuration.put(AwsConstants.REGION_FIELD_NAME, "us-east-1");
        return configuration;
    }

    private static IApplicationContext appCtx() {
        IExternalStatsTracker tracker = new IExternalStatsTracker() {
            @Override
            public String resolveName(Map<String, String> configuration) {
                return configuration.get(LINK);
            }

            @Override
            public void incrementAwsAssumeRoleFailure(String name, AwsAssumeRoleFailureReason reason) {
                // not counted here
            }
        };
        ExternalProperties properties = mock(ExternalProperties.class);
        when(properties.getAwsAssumeRoleDuration()).thenReturn(3600);
        when(properties.getAwsAssumeRoleStaleTime()).thenReturn(60);
        when(properties.getAwsAssumeRolePrefetchTime()).thenReturn(300);
        when(properties.getAwsAssumeRoleAsyncRefreshEnabled()).thenReturn(false);
        IApplicationContext appCtx = mock(IApplicationContext.class);
        when(appCtx.getExternalStatsTracker()).thenReturn(tracker);
        when(appCtx.getExternalProperties()).thenReturn(properties);
        return appCtx;
    }

    private void handleImds(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        if ("PUT".equals(exchange.getRequestMethod())) {
            respond(exchange, 200, "token");
        } else if (path.endsWith("/security-credentials/")) {
            respond(exchange, 200, IMDS_ROLE);
        } else if (path.endsWith("/security-credentials/" + IMDS_ROLE)) {
            int n = imdsFetches.incrementAndGet();
            if (imdsFailing) {
                respond(exchange, 500, "throttled");
                return;
            }
            String expiration = Instant.now().plus(imdsLifetime).truncatedTo(ChronoUnit.SECONDS).toString();
            respond(exchange, 200,
                    "{\"Code\":\"Success\",\"Type\":\"AWS-HMAC\",\"AccessKeyId\":\"IMDS" + n
                            + "\",\"SecretAccessKey\":\"s\",\"Token\":\"t\",\"Expiration\":\"" + expiration
                            + "\",\"LastUpdated\":\"" + Instant.now().truncatedTo(ChronoUnit.SECONDS) + "\"}");
        } else {
            respond(exchange, 404, "");
        }
    }

    private void handleSts(HttpExchange exchange) throws IOException {
        exchange.getRequestBody().readAllBytes();
        if (stsFailuresLeft > 0) {
            stsFailuresLeft--;
            exchange.getResponseHeaders().add("Content-Type", "text/xml");
            respond(exchange, 400,
                    "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><Error>"
                            + "<Type>Sender</Type><Code>Throttling</Code><Message>Rate exceeded</Message></Error>"
                            + "<RequestId>r</RequestId></ErrorResponse>");
            return;
        }
        if (stsDenying) {
            exchange.getResponseHeaders().add("Content-Type", "text/xml");
            respond(exchange, 403,
                    "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><Error>"
                            + "<Type>Sender</Type><Code>AccessDenied</Code><Message>denied</Message></Error>"
                            + "<RequestId>r</RequestId></ErrorResponse>");
            return;
        }
        int n = assumeRoles.incrementAndGet();
        String expiration = Instant.now().plus(stsLifetime).truncatedTo(ChronoUnit.SECONDS).toString();
        exchange.getResponseHeaders().add("Content-Type", "text/xml");
        respond(exchange, 200,
                "<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">"
                        + "<AssumeRoleResult><Credentials><AccessKeyId>ASIA" + n + "</AccessKeyId>"
                        + "<SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken><Expiration>" + expiration
                        + "</Expiration></Credentials><AssumedRoleUser><Arn>" + ROLE_ARN + "/session</Arn>"
                        + "<AssumedRoleId>id:session</AssumedRoleId></AssumedRoleUser></AssumeRoleResult>"
                        + "<ResponseMetadata><RequestId>r</RequestId></ResponseMetadata></AssumeRoleResponse>");
    }

    private void handleS3(HttpExchange exchange) throws IOException {
        exchange.getRequestBody().readAllBytes();
        Matcher matcher = ACCESS_KEY.matcher(String.valueOf(exchange.getRequestHeaders().getFirst("Authorization")));
        s3AccessKeys.add(matcher.find() ? matcher.group(1) : "none");
        exchange.getResponseHeaders().add("Content-Type", "application/xml");
        if (s3ExpiredLeft.getAndDecrement() > 0) {
            respond(exchange, 400, "<Error><Code>ExpiredToken</Code><Message>The provided token has expired."
                    + "</Message><RequestId>r</RequestId></Error>");
            return;
        }
        respond(exchange, 200,
                "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                        + "<Name>bucket</Name><Prefix></Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys>"
                        + "<IsTruncated>false</IsTruncated></ListBucketResult>");
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static HttpServer server(Handler handler) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", handler::handle);
        server.setExecutor(Executors.newCachedThreadPool());
        server.start();
        return server;
    }

    private static String url(HttpServer server) {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @FunctionalInterface
    private interface Handler {
        void handle(HttpExchange exchange) throws IOException;
    }

    @FunctionalInterface
    private interface ConfigurationSupplier {
        Map<String, String> get();
    }
}
