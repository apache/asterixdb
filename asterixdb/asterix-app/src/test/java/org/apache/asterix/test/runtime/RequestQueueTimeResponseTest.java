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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.asterix.api.common.AsterixHyracksIntegrationUtil;
import org.apache.asterix.common.api.Duration;
import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * A request reports the time it waited for one of the server's request threads as {@code requestQueueTime}. Each
 * test occupies every such thread with requests that wait for the compilation lock, which the test holds, so the
 * requests behind them wait in the server's queue for a known time; a runtimets fixture cannot do that.
 */
public class RequestQueueTimeResponseTest {

    private static final AsterixHyracksIntegrationUtil integrationUtil = new AsterixHyracksIntegrationUtil();
    private static final String CC_QUERY_SERVICE = "http://localhost:19002/query/service";
    private static final String NC_QUERY_SERVICE = "http://localhost:19004/query/service";
    private static final String DATAVERSE = "requestqueue";
    private static final String QUERY = "SELECT VALUE COUNT(*) FROM " + DATAVERSE + ".ds;";
    // more than a server has request threads, and fewer than those and its queue hold together
    private static final int REQUESTS = 40;
    private static final long HOLD_MILLIS = 2000;
    // a request starts waiting some time after the lock is taken, so it reports less than the hold
    private static final long MIN_REPORTED_NANOS = TimeUnit.MILLISECONDS.toNanos(HOLD_MILLIS / 2);
    private static final Pattern REQUEST_QUEUE_TIME = Pattern.compile("\"requestQueueTime\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern LOCK_WAIT_TIME = Pattern.compile("\"lockWaitTime\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern FIRST_RESULT = Pattern.compile("\"results\"\\s*:\\s*\\[\\s*([0-9]+)");
    private static final ExecutorService executor = Executors.newFixedThreadPool(REQUESTS);

    @BeforeClass
    public static void setUp() throws Exception {
        integrationUtil.init(true, AsterixHyracksIntegrationUtil.DEFAULT_CONF_FILE);
        assertSuccess(post(CC_QUERY_SERVICE,
                request("DROP DATAVERSE " + DATAVERSE + " IF EXISTS; CREATE DATAVERSE " + DATAVERSE + "; CREATE TYPE "
                        + DATAVERSE + ".t AS {id: bigint}; CREATE DATASET " + DATAVERSE + ".ds(t) PRIMARY KEY id;",
                        null, null)));
    }

    @AfterClass
    public static void tearDown() throws Exception {
        executor.shutdownNow();
        integrationUtil.deinit(true);
    }

    @Test
    public void queuedOnCc() throws Exception {
        assertQueuedRequestsReportTheirWait(CC_QUERY_SERVICE, "queue-wait-cc");
    }

    @Test
    public void queuedOnNc() throws Exception {
        assertQueuedRequestsReportTheirWait(NC_QUERY_SERVICE, "queue-wait-nc");
    }

    @Test
    public void requestThatDidNotQueueReportsAShortWait() throws Exception {
        for (String endpoint : new String[] { CC_QUERY_SERVICE, NC_QUERY_SERVICE }) {
            for (String mode : new String[] { null, "deferred", "async" }) {
                String body = post(endpoint, request(QUERY, mode, null));
                Assert.assertTrue(body, nanos(REQUEST_QUEUE_TIME, body) < MIN_REPORTED_NANOS);
            }
        }
    }

    private static void assertQueuedRequestsReportTheirWait(String endpoint, String contextId) throws Exception {
        ICcApplicationContext appCtx = (ICcApplicationContext) integrationUtil.cc.getApplicationContext();
        Lock compilationLock = appCtx.getCompilationLock().writeLock();
        List<Future<String>> responses = new ArrayList<>();
        long start = System.nanoTime();
        compilationLock.lock();
        try {
            for (int i = 0; i < REQUESTS; i++) {
                responses.add(executor.submit(() -> post(endpoint, request(QUERY, null, contextId))));
            }
            Thread.sleep(HOLD_MILLIS);
            for (Future<String> response : responses) {
                Assert.assertFalse("a request did not wait", response.isDone());
            }
        } finally {
            compilationLock.unlock();
        }
        int queued = 0;
        int started = 0;
        for (Future<String> response : responses) {
            String body = response.get(2, TimeUnit.MINUTES);
            assertSuccess(body);
            long queueWait = nanos(REQUEST_QUEUE_TIME, body);
            long lockWait = nanos(LOCK_WAIT_TIME, body);
            // a request waited for a thread or, having got one, for the lock; it reports each as what it was
            if (queueWait >= MIN_REPORTED_NANOS) {
                queued++;
                Assert.assertTrue(body, lockWait < MIN_REPORTED_NANOS);
            } else {
                started++;
                Assert.assertTrue(body, lockWait >= MIN_REPORTED_NANOS);
            }
            // and no more than it could have waited
            Assert.assertTrue(body, queueWait < System.nanoTime() - start);
        }
        Assert.assertTrue("no request waited in the queue", queued > 0);
        Assert.assertTrue("no request got a thread", started > 0);
        // each request's own record says the same, though it is kept on the CC and the wait was on this node
        double minSeconds = HOLD_MILLIS / 2000d;
        Assert.assertEquals(queued, recorded(contextId, "r.requestQueueTime >= " + minSeconds));
        Assert.assertEquals(started,
                recorded(contextId, "r.requestQueueTime < " + minSeconds + " AND r.lockWaitTime >= " + minSeconds));
    }

    /** @return how many of the requests sent with the context id have ended with a record the condition holds for */
    private static int recorded(String contextId, String condition) throws Exception {
        String body = post(CC_QUERY_SERVICE, request("SELECT VALUE COUNT(*) FROM completed_requests() r"
                + " WHERE r.clientContextID = \"" + contextId + "\" AND " + condition + ";", null, null));
        Matcher matcher = FIRST_RESULT.matcher(body);
        Assert.assertTrue(body, matcher.find());
        return Integer.parseInt(matcher.group(1));
    }

    private static long nanos(Pattern metric, String body) throws Exception {
        Matcher matcher = metric.matcher(body);
        Assert.assertTrue("no " + metric + " in " + body, matcher.find());
        return Duration.parseDurationStringToNanos(matcher.group(1));
    }

    private static void assertSuccess(String body) {
        Assert.assertTrue(body, body.contains("\"status\": \"success\"") || body.contains("\"status\":\"success\""));
    }

    private static String request(String statement, String mode, String contextId) {
        String escaped = statement.replace("\\", "\\\\").replace("\"", "\\\"");
        return "{\"statement\": \"" + escaped + "\"" + (mode != null ? ", \"mode\": \"" + mode + "\"" : "")
                + (contextId != null ? ", \"client_context_id\": \"" + contextId + "\"" : "") + "}";
    }

    private static String post(String endpoint, String body) throws Exception {
        // bounded, so that a request left waiting by a failed test cannot hang the run
        RequestConfig config = RequestConfig.custom().setSocketTimeout((int) TimeUnit.MINUTES.toMillis(2)).build();
        try (CloseableHttpClient httpClient = HttpClients.custom().setDefaultRequestConfig(config).build()) {
            HttpPost request = new HttpPost(endpoint);
            request.setHeader("Content-Type", "application/json");
            request.setEntity(new StringEntity(body, StandardCharsets.UTF_8));
            try (CloseableHttpResponse response = httpClient.execute(request)) {
                return EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
            }
        }
    }
}
