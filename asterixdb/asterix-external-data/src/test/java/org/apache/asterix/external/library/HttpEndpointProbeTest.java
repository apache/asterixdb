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
package org.apache.asterix.external.library;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.asterix.common.functions.HttpEndpoint;
import org.apache.asterix.common.functions.HttpOAuthClient;
import org.apache.asterix.common.functions.IHttpEgressPolicy;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

public class HttpEndpointProbeTest {

    private static final int TIMEOUT_SECONDS = 10;
    private static final String BEARER = "Bearer secret";

    private HttpServer server;
    private CloseableHttpClient client;
    private String base;
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private final AtomicInteger tokensIssued = new AtomicInteger();
    private volatile int tokenStatus = 200;

    @Before
    public void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/guarded", exchange -> {
            String authorization = exchange.getRequestHeaders().getFirst("Authorization");
            respond(exchange, BEARER.equals(authorization) || "Bearer issued-1".equals(authorization) ? 200 : 401, "");
        });
        server.createContext("/post-only", exchange -> respond(exchange, 405, ""));
        server.createContext("/moved", exchange -> {
            exchange.getResponseHeaders().add("Location", base + "/guarded");
            respond(exchange, 302, "");
        });
        // a body that never ends: the probe must not try to read it
        server.createContext("/endless", exchange -> {
            exchange.sendResponseHeaders(200, 0);
            byte[] chunk = new byte[8192];
            try {
                while (true) {
                    exchange.getResponseBody().write(chunk);
                }
            } catch (IOException e) {
                exchange.close();
            }
        });
        server.createContext("/token", exchange -> {
            if (tokenStatus != 200) {
                respond(exchange, tokenStatus, "{}");
                return;
            }
            respond(exchange, 200, "{\"access_token\":\"issued-" + tokensIssued.incrementAndGet()
                    + "\",\"token_type\":\"Bearer\",\"expires_in\":3600}");
        });
        server.start();
        base = "http://127.0.0.1:" + server.getAddress().getPort();
        client = HttpFunctionConnectionManager.createClient(IHttpEgressPolicy.ALLOW_ALL);
    }

    @After
    public void tearDown() throws IOException {
        client.close();
        server.stop(0);
    }

    private void respond(HttpExchange exchange, int status, String body) throws IOException {
        requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        if (bytes.length > 0) {
            exchange.getResponseBody().write(bytes);
        }
        exchange.close();
    }

    private static HttpEndpoint endpoint(String url, String authorization, HttpOAuthClient oauthClient) {
        return new HttpEndpoint(url, authorization == null ? Map.of() : Map.of("Authorization", authorization), null,
                oauthClient);
    }

    private List<String> probe(CloseableHttpClient probed, HttpEndpoint endpoint, String url) {
        List<String> report = new ArrayList<>();
        HttpEndpointProbe.probe(probed, endpoint, url, TIMEOUT_SECONDS, new HttpEndpointProbe.IReport() {
            @Override
            public void passed(String stage, String detail) {
                report.add(stage + " passed");
            }

            @Override
            public void failed(String stage, HyracksDataException error) {
                report.add(stage + " failed " + error.getErrorCode());
            }

            @Override
            public void undetermined(String stage, String detail) {
                report.add(stage + " undetermined");
            }
        });
        return report;
    }

    private List<String> probe(String path, String authorization) {
        return probe(client, endpoint(base + path, authorization, null), base + path);
    }

    @Test
    public void acceptedCredentialsPassBothStages() {
        assertEquals(List.of("connect passed", "authenticate passed"), probe("/guarded", BEARER));
        assertEquals(List.of("GET /guarded"), requests);
    }

    @Test
    public void refusedCredentialsFailOnlyAuthentication() {
        assertEquals(List.of("connect passed", "authenticate failed 207"), probe("/guarded", "Bearer wrong"));
    }

    @Test
    public void anAnswerWithoutCredentialsSaysNothingOfAuthentication() {
        assertEquals(List.of("connect passed"), probe("/post-only", null).subList(0, 1));
        assertEquals(List.of("connect passed", "authenticate undetermined"), probe("/post-only", BEARER));
    }

    @Test
    public void aRedirectIsNotFollowed() {
        assertEquals(List.of("connect passed", "authenticate undetermined"), probe("/moved", BEARER));
        assertEquals(List.of("GET /moved"), requests);
    }

    @Test
    public void theBodyIsNotRead() {
        long start = System.nanoTime();
        assertEquals(List.of("connect passed", "authenticate passed"), probe("/endless", BEARER));
        assertTrue(System.nanoTime() - start < java.util.concurrent.TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS));
    }

    @Test
    public void anUnreachableServerFailsToConnect() throws IOException {
        server.stop(0);
        assertEquals(List.of("connect failed 205"), probe("/guarded", BEARER));
    }

    @Test
    public void aUrlWithParametersIsNotRequested() {
        assertEquals(List.of("connect undetermined"), probe("/guarded/{id}", BEARER));
        assertTrue(requests.isEmpty());
    }

    @Test
    public void aRequestThePolicyRefusesIsNotSent() throws IOException {
        IHttpEgressPolicy refuseAll = (host, addresses) -> {
            throw HyracksDataException.create(new IOException(host + " is not allowed"));
        };
        try (CloseableHttpClient refusing = HttpFunctionConnectionManager.createClient(refuseAll)) {
            assertEquals(List.of("connect undetermined"),
                    probe(refusing, endpoint(base + "/guarded", BEARER, null), base + "/guarded"));
            HttpOAuthClient oauthClient = new HttpOAuthClient(base + "/token", "client", "secret", null);
            assertEquals(List.of("token undetermined"),
                    probe(refusing, endpoint(base + "/guarded", null, oauthClient), base + "/guarded"));
        }
        assertTrue(requests.isEmpty());
    }

    @Test
    public void anOAuthClientIsIssuedAFreshTokenThatTheRequestCarries() {
        HttpOAuthClient oauthClient = new HttpOAuthClient(base + "/token", "probe-fresh", "secret", null);
        HttpEndpoint endpoint = endpoint(base + "/guarded", null, oauthClient);
        assertEquals(List.of("token passed", "connect passed", "authenticate passed"),
                probe(client, endpoint, base + "/guarded"));
        // a second probe does not pass on the first one's token
        probe(client, endpoint, null);
        assertEquals(2, tokensIssued.get());
    }

    @Test
    public void aRefusedOAuthClientFailsBeforeTheEndpointIsTried() {
        tokenStatus = 401;
        HttpOAuthClient oauthClient = new HttpOAuthClient(base + "/token", "probe-refused", "secret", null);
        assertEquals(List.of("token failed 207"),
                probe(client, endpoint(base + "/guarded", null, oauthClient), base + "/guarded"));
        assertEquals(List.of("POST /token"), requests);
    }

    @Test
    public void withoutAUrlOnlyTheTokenIsTested() {
        HttpOAuthClient oauthClient = new HttpOAuthClient(base + "/token", "probe-token-only", "secret", null);
        assertEquals(List.of("token passed"), probe(client, endpoint(base + "/guarded", null, oauthClient), null));
        assertEquals(List.of("POST /token"), requests);
    }
}
