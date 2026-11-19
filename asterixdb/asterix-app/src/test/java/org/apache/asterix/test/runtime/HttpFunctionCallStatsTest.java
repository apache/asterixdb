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
package org.apache.asterix.test.runtime;

import static org.apache.asterix.test.runtime.ExecutionTestUtil.integrationUtil;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.EnumMap;
import java.util.Map;

import org.apache.asterix.common.api.INcApplicationContext;
import org.apache.asterix.common.functions.HttpFunctionStats;
import org.apache.asterix.common.functions.HttpFunctionStats.Counter;
import org.apache.asterix.common.functions.HttpFunctionStats.Counters;
import org.apache.asterix.common.utils.Servlets;
import org.apache.asterix.test.common.HttpFunctionMockServer;
import org.apache.asterix.test.common.TestExecutor;
import org.apache.asterix.testframework.context.TestCaseContext.OutputFormat;
import org.apache.hyracks.control.nc.NodeControllerService;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Calls external HTTP functions against a local {@link HttpFunctionMockServer} and checks what the nodes'
 * {@link HttpFunctionStats} counted, so that the counting in the evaluator, and not only the counters, is tested.
 * Each test reads the counts before and after its query, so the tests do not depend on each other.
 */
public class HttpFunctionCallStatsTest {

    private static final String CONFIG_FILE = "src/test/resources/cc-http-function.conf";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final OutputFormat FORMAT = OutputFormat.CLEAN_JSON;
    private static final String OAUTH_CLIENT = "stats";
    // the certificate of the mock server, which the functions over TLS trust
    private static final String CERTIFICATE = String.join("\n", "-----BEGIN CERTIFICATE-----",
            "MIIBUTCB+KADAgECAggxBTH93Sc6kzAKBggqhkjOPQQDAjAUMRIwEAYDVQQDEwkx",
            "MjcuMC4wLjEwIBcNMjYxMTA5MjAxOTA1WhgPMjEyNjEwMTYyMDE5MDVaMBQxEjAQ",
            "BgNVBAMTCTEyNy4wLjAuMTBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABHnNSvgh",
            "kUlVlzs7WxjekuGCWnTP1LwHFiM0KJjxIg0eeQc2/guaxN3Xa3vrBRH5mgOBoRmG",
            "R0oWS4X8otn0RLejMjAwMB0GA1UdDgQWBBQKBDoFywwkCxcfctfZVZivU7UfhDAP",
            "BgNVHREECDAGhwR/AAABMAoGCCqGSM49BAMCA0gAMEUCIHRTVnKlOW/AF/zhhaqc",
            "t8j3Ab29/4U6mjqRv7cFmA4SAiEAtKtOvva8FwlE8WC8WZo2Jn8pB+IY/cuHcsQ+", "qX7PRcM=",
            "-----END CERTIFICATE-----");

    private static HttpFunctionMockServer mockServer;
    private static TestExecutor testExecutor;

    @BeforeClass
    public static void setUp() throws Exception {
        mockServer = HttpFunctionMockServer.start();
        testExecutor = new TestExecutor();
        LangExecutionUtil.setUp(CONFIG_FILE, testExecutor);
        ddl("DROP DATAVERSE stats IF EXISTS; CREATE DATAVERSE stats;");
        ddl("CREATE EXTERNAL FUNCTION stats.echo(a) AT 'http://127.0.0.1:19371/echo';");
        ddl("CREATE EXTERNAL FUNCTION stats.status(code) AT 'http://127.0.0.1:19371/status/{code}';");
        ddl("CREATE EXTERNAL FUNCTION stats.statusOrNull(code) AT 'http://127.0.0.1:19371/status/{code}'"
                + " WITH { \"on-error\": \"null\" };");
        ddl("CREATE EXTERNAL FUNCTION stats.throttled(status, failures, id)"
                + " AT 'http://127.0.0.1:19371/throttled/{status}/{failures}/{id}' WITH { \"timeout\": 4 };");
        ddl("CREATE EXTERNAL FUNCTION stats.oauth(a) AT 'https://127.0.0.1:19372/oauth/echo' WITH {"
                + " \"oauthTokenUri\": \"https://127.0.0.1:19372/token\", \"oauthClientId\": \"" + OAUTH_CLIENT
                + "\", \"oauthClientSecret\": \"se+cr:et\", \"certificates\": \"" + CERTIFICATE + "\" };");
    }

    @AfterClass
    public static void tearDown() throws Exception {
        try {
            LangExecutionUtil.tearDown();
        } finally {
            mockServer.stop();
        }
    }

    @Test
    public void callIsCountedWithItsBytes() throws Exception {
        Map<Counter, Long> before = nodeCounts();
        JsonNode result = query("SELECT VALUE stats.echo('x');");
        Map<Counter, Long> delta = delta(before);
        assertEquals("GET", result.get("method").asText());
        assertEquals(delta.toString(), 1, (long) delta.get(Counter.CALLS));
        assertTrue(delta.get(Counter.BYTES_SENT) > 0);
        assertTrue(delta.get(Counter.BYTES_RECEIVED) > 0);
        assertTrue(delta.get(Counter.CALL_NANOS) > 0);
        assertEquals(0, (long) delta.get(Counter.RETRIES));
        assertNoFailures(delta);
        assertTrue(functionCounts("echo").get(Counter.CALLS) >= 1);
    }

    @Test
    public void throttledRequestsAreCountedAsRetries() throws Exception {
        Map<Counter, Long> before = nodeCounts();
        JsonNode result = query("SELECT VALUE stats.throttled(429, 2, 'statsRetries');");
        Map<Counter, Long> delta = delta(before);
        assertEquals(3, result.get("attempts").asInt());
        assertEquals(delta.toString(), 1, (long) delta.get(Counter.CALLS));
        assertEquals(2, (long) delta.get(Counter.RETRIES));
        assertNoFailures(delta);
    }

    @Test
    public void failureMadeNullIsCounted() throws Exception {
        Map<Counter, Long> before = nodeCounts();
        JsonNode result = query("SELECT VALUE stats.statusOrNull(500);");
        Map<Counter, Long> delta = delta(before);
        assertTrue(result.isNull());
        assertEquals(delta.toString(), 1, (long) delta.get(Counter.CALLS));
        assertEquals(1, (long) delta.get(Counter.FAILED_STATUS));
    }

    @Test
    public void failureOfTheQueryIsCounted() throws Exception {
        Map<Counter, Long> before = nodeCounts();
        assertThrows(Exception.class, () -> query("SELECT VALUE stats.status(404);"));
        Map<Counter, Long> delta = delta(before);
        assertEquals(delta.toString(), 1, (long) delta.get(Counter.CALLS));
        assertEquals(1, (long) delta.get(Counter.FAILED_STATUS));
    }

    @Test
    public void requestSentAgainWithANewTokenIsCountedOnce() throws Exception {
        Map<Counter, Long> before = nodeCounts();
        query("SELECT VALUE stats.oauth(1);");
        Map<Counter, Long> first = delta(before);
        assertEquals(1, (long) first.get(Counter.CALLS));
        assertNoFailures(first);
        // the node's cached token is no longer accepted, so the next call is answered 401 and sent again
        mockServer.revokeToken(OAUTH_CLIENT);
        before = nodeCounts();
        JsonNode result = query("SELECT VALUE stats.oauth(1);");
        Map<Counter, Long> second = delta(before);
        assertTrue(result.get("authorization").asText().startsWith("Bearer " + OAUTH_CLIENT + "."));
        assertEquals(second.toString(), 1, (long) second.get(Counter.CALLS));
        assertNoFailures(second);
        // both requests, of the same size, are sent: the token is replaced by one as long
        assertEquals(2 * first.get(Counter.BYTES_SENT), (long) second.get(Counter.BYTES_SENT));
    }

    private static void assertNoFailures(Map<Counter, Long> delta) {
        for (Counter counter : new Counter[] { Counter.FAILED_STATUS, Counter.FAILED_TIMEOUT,
                Counter.FAILED_RATE_LIMITED, Counter.FAILED_BLOCKED, Counter.FAILED_OTHER }) {
            assertEquals(counter.name(), 0, (long) delta.get(counter));
        }
    }

    private static void ddl(String statements) throws Exception {
        testExecutor.executeSqlppUpdateOrDdl(statements, FORMAT);
    }

    // the single result of a query
    private static JsonNode query(String statement) throws Exception {
        try (InputStream in = testExecutor.executeQueryService(statement,
                testExecutor.getEndpoint(Servlets.QUERY_SERVICE), FORMAT, StandardCharsets.UTF_8)) {
            JsonNode results = OBJECT_MAPPER.readTree(in).get("results");
            assertEquals(1, results.size());
            return results.get(0);
        }
    }

    // the counts of all the nodes, since a query can call a function on any of them
    private static Map<Counter, Long> nodeCounts() {
        Map<Counter, Long> counts = new EnumMap<>(Counter.class);
        for (NodeControllerService nc : integrationUtil.ncs) {
            add(counts, stats(nc).getNodeCounters());
        }
        return counts;
    }

    private static Map<Counter, Long> functionCounts(String name) {
        Map<Counter, Long> counts = new EnumMap<>(Counter.class);
        for (NodeControllerService nc : integrationUtil.ncs) {
            stats(nc).getAllFunctionCounters().forEach((function, counters) -> {
                if (function.getName().equals(name)) {
                    add(counts, counters);
                }
            });
        }
        return counts;
    }

    private static void add(Map<Counter, Long> counts, Counters counters) {
        for (Counter counter : Counter.values()) {
            counts.merge(counter, counters.get(counter), Long::sum);
        }
    }

    private static Map<Counter, Long> delta(Map<Counter, Long> before) {
        Map<Counter, Long> delta = nodeCounts();
        delta.replaceAll((counter, count) -> count - before.get(counter));
        return delta;
    }

    private static HttpFunctionStats stats(NodeControllerService nc) {
        return ((INcApplicationContext) nc.getApplicationContext()).getHttpFunctionStats();
    }
}
