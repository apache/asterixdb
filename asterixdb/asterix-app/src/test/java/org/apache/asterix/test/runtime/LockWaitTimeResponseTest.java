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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.asterix.api.common.AsterixHyracksIntegrationUtil;
import org.apache.asterix.common.api.Duration;
import org.apache.asterix.common.api.IMetadataLockManager;
import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.common.metadata.LockList;
import org.apache.asterix.common.metadata.MetadataConstants;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * A statement reports the time it waited for its metadata locks as {@code lockWaitTime}. Each test holds a lock
 * the statement under test needs, so that it has to wait for a known time; a runtimets fixture cannot hold a lock.
 * The lock is either the dataset's exclusive modification lock, which DML statements on a dataset take in turn,
 * or the compilation lock, which is not a metadata lock and is counted separately.
 */
public class LockWaitTimeResponseTest {

    private static final AsterixHyracksIntegrationUtil integrationUtil = new AsterixHyracksIntegrationUtil();
    private static final String CC_QUERY_SERVICE = "http://localhost:19002/query/service";
    private static final String NC_QUERY_SERVICE = "http://localhost:19004/query/service";
    private static final String DATAVERSE = "lockwait";
    private static final String DATASET = "ds";
    private static final String QUERY = "SELECT VALUE COUNT(*) FROM " + DATAVERSE + "." + DATASET + ";";
    private static final long HOLD_MILLIS = 2000;
    // the statement starts waiting some time after the lock is taken, so it reports less than the hold
    private static final long MIN_REPORTED_NANOS = TimeUnit.MILLISECONDS.toNanos(HOLD_MILLIS / 2);
    private static final Pattern LOCK_WAIT_TIME = Pattern.compile("\"lockWaitTime\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern HANDLE = Pattern.compile("\"handle\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern FIRST_RESULT = Pattern.compile("\"results\"\\s*:\\s*\\[\\s*([0-9.Ee+-]+)");
    private static final double MIN_RECORDED_SECONDS = HOLD_MILLIS / 2000d;
    private static final AtomicInteger contextIds = new AtomicInteger();
    private static final ExecutorService executor = Executors.newSingleThreadExecutor();

    @BeforeClass
    public static void setUp() throws Exception {
        integrationUtil.init(true, AsterixHyracksIntegrationUtil.DEFAULT_CONF_FILE);
        assertSuccess(post(CC_QUERY_SERVICE,
                request("DROP DATAVERSE " + DATAVERSE + " IF EXISTS; CREATE DATAVERSE " + DATAVERSE + "; CREATE TYPE "
                        + DATAVERSE + ".t AS {id: bigint}; CREATE DATASET " + DATAVERSE + "." + DATASET
                        + "(t) PRIMARY KEY id;", null, null)));
    }

    @AfterClass
    public static void tearDown() throws Exception {
        executor.shutdownNow();
        integrationUtil.deinit(true);
    }

    @Test
    public void insertOnCc() throws Exception {
        assertReportsWait(CC_QUERY_SERVICE, "INSERT INTO " + DATAVERSE + "." + DATASET + " ([{\"id\": 1}]);", null);
    }

    @Test
    public void upsertDeferredOnCc() throws Exception {
        assertReportsWait(CC_QUERY_SERVICE, "UPSERT INTO " + DATAVERSE + "." + DATASET + " ([{\"id\": 2}]);",
                "deferred");
    }

    @Test
    public void upsertOnNc() throws Exception {
        assertReportsWait(NC_QUERY_SERVICE, "UPSERT INTO " + DATAVERSE + "." + DATASET + " ([{\"id\": 3}]);", null);
    }

    @Test
    public void deleteDeferredOnNc() throws Exception {
        assertReportsWait(NC_QUERY_SERVICE, "DELETE FROM " + DATAVERSE + "." + DATASET + " d WHERE d.id = 3;",
                "deferred");
    }

    @Test
    public void insertReturningOnNc() throws Exception {
        assertReportsWait(NC_QUERY_SERVICE,
                "INSERT INTO " + DATAVERSE + "." + DATASET + " AS d ([{\"id\": 4}]) RETURNING d.id;", null);
    }

    @Test
    public void insertReturningDeferredOnNc() throws Exception {
        assertReportsWait(NC_QUERY_SERVICE,
                "INSERT INTO " + DATAVERSE + "." + DATASET + " AS d ([{\"id\": 5}]) RETURNING d.id;", "deferred");
    }

    @Test
    public void insertWaitingForCompilationOnCc() throws Exception {
        assertReportsCompilationWait(CC_QUERY_SERVICE,
                "INSERT INTO " + DATAVERSE + "." + DATASET + " ([{\"id\": 7}]);");
    }

    @Test
    public void queryWaitingForCompilationOnNc() throws Exception {
        assertReportsCompilationWait(NC_QUERY_SERVICE, QUERY);
    }

    @Test
    public void uncontendedStatementReportsAShortWait() throws Exception {
        for (String endpoint : new String[] { CC_QUERY_SERVICE, NC_QUERY_SERVICE }) {
            String body = post(endpoint,
                    request("UPSERT INTO " + DATAVERSE + "." + DATASET + " ([{\"id\": 6}]);", null, null));
            assertSuccess(body);
            Assert.assertTrue(body, lockWaitNanos(body) < MIN_REPORTED_NANOS);
        }
    }

    /** An async request hands out its handle once the statement holds its locks, so it knows how long that took. */
    @Test
    public void asyncResponseReportsItsWait() throws Exception {
        ICcApplicationContext appCtx = (ICcApplicationContext) integrationUtil.cc.getApplicationContext();
        Lock compilationLock = appCtx.getCompilationLock().writeLock();
        Future<String> response;
        compilationLock.lock();
        try {
            response = executor.submit(() -> post(CC_QUERY_SERVICE, request(QUERY, "async", null)));
            Thread.sleep(HOLD_MILLIS);
            Assert.assertFalse("the statement did not wait for the lock", response.isDone());
        } finally {
            compilationLock.unlock();
        }
        String body = response.get(2, TimeUnit.MINUTES);
        Assert.assertTrue(body, HANDLE.matcher(body).find());
        Assert.assertTrue(body, lockWaitNanos(body) >= MIN_REPORTED_NANOS);
    }

    /** Fetching a result by its handle is not the statement, and does not know how long the statement waited. */
    @Test
    public void resultFetchReportsNoWait() throws Exception {
        String body = post(CC_QUERY_SERVICE, request(QUERY, "deferred", null));
        assertSuccess(body);
        Matcher handle = HANDLE.matcher(body);
        Assert.assertTrue(body, handle.find());
        String result = execute(new HttpGet(handle.group(1).replace("\\/", "/")));
        Assert.assertTrue(result, result.contains("\"results\""));
        Assert.assertFalse(result, LOCK_WAIT_TIME.matcher(result).find());
    }

    /**
     * The NC gives up on a request that outlasts its timeout, and cancels it. What the request did until then is
     * in the answer the CC sends once it has stopped, so the NC has to wait for that answer to report it.
     */
    @Test
    public void upsertTimingOutOnNcReportsItsWait() throws Exception {
        ICcApplicationContext appCtx = (ICcApplicationContext) integrationUtil.cc.getApplicationContext();
        LockList held = new LockList();
        appCtx.getMetadataLockManager().acquireDatasetExclusiveModificationLock(held,
                MetadataConstants.DEFAULT_DATABASE, DataverseName.createSinglePartName(DATAVERSE), DATASET);
        String body;
        try {
            body = post(NC_QUERY_SERVICE, request("UPSERT INTO " + DATAVERSE + "." + DATASET + " ([{\"id\": 7}]);",
                    null, null, HOLD_MILLIS + "ms"));
        } finally {
            held.unlock();
        }
        Assert.assertTrue(body, body.contains("\"status\": \"timeout\"") || body.contains("\"status\":\"timeout\""));
        Assert.assertTrue(body, lockWaitNanos(body) >= MIN_REPORTED_NANOS);
    }

    private static void assertReportsWait(String endpoint, String statement, String mode) throws Exception {
        ICcApplicationContext appCtx = (ICcApplicationContext) integrationUtil.cc.getApplicationContext();
        IMetadataLockManager lockManager = appCtx.getMetadataLockManager();
        LockList held = new LockList();
        lockManager.acquireDatasetExclusiveModificationLock(held, MetadataConstants.DEFAULT_DATABASE,
                DataverseName.createSinglePartName(DATAVERSE), DATASET);
        // nothing a listing of the requests needs is held, so the wait can be read while it lasts
        assertReportsWait(endpoint, statement, mode, held::unlock, true);
    }

    private static void assertReportsCompilationWait(String endpoint, String statement) throws Exception {
        ICcApplicationContext appCtx = (ICcApplicationContext) integrationUtil.cc.getApplicationContext();
        Lock compilationLock = appCtx.getCompilationLock().writeLock();
        compilationLock.lock();
        assertReportsWait(endpoint, statement, null, compilationLock::unlock, false);
    }

    // the caller holds the lock on this thread; unlock releases it
    private static void assertReportsWait(String endpoint, String statement, String mode, Runnable unlock,
            boolean readWhileWaiting) throws Exception {
        String contextId = "lock-wait-" + contextIds.incrementAndGet();
        Future<String> response;
        try {
            response = executor.submit(() -> post(endpoint, request(statement, mode, contextId)));
            Thread.sleep(HOLD_MILLIS);
            Assert.assertFalse("the statement did not wait for the lock", response.isDone());
            if (readWhileWaiting) {
                double waiting = recorded("active_requests", "lockWaitTime", contextId);
                Assert.assertTrue("a wait under way reads " + waiting, waiting >= MIN_RECORDED_SECONDS);
            }
        } finally {
            unlock.run();
        }
        String body = response.get(2, TimeUnit.MINUTES);
        assertSuccess(body);
        long reported = lockWaitNanos(body);
        Assert.assertTrue(body, reported >= MIN_REPORTED_NANOS);
        // and no more than the statement could have waited
        Assert.assertTrue(body, reported < TimeUnit.MILLISECONDS.toNanos(HOLD_MILLIS * 5));
        // the request's own record says the same once it has ended
        double recorded = recorded("completed_requests", "lockWaitTime", contextId);
        Assert.assertTrue("recorded " + recorded, recorded >= MIN_RECORDED_SECONDS && recorded < HOLD_MILLIS / 200d);
    }

    /** @return the value the request reports for a field in the given listing of requests, in seconds */
    private static double recorded(String listing, String field, String contextId) throws Exception {
        String body = post(CC_QUERY_SERVICE, request("SELECT VALUE r." + field + " FROM " + listing
                + "() r WHERE r.clientContextID = \"" + contextId + "\";", null, null));
        Matcher matcher = FIRST_RESULT.matcher(body);
        Assert.assertTrue("no " + field + " of " + contextId + " in " + body, matcher.find());
        return Double.parseDouble(matcher.group(1));
    }

    private static long lockWaitNanos(String body) throws Exception {
        Matcher matcher = LOCK_WAIT_TIME.matcher(body);
        Assert.assertTrue("no lockWaitTime in " + body, matcher.find());
        return Duration.parseDurationStringToNanos(matcher.group(1));
    }

    private static void assertSuccess(String body) {
        Assert.assertTrue(body, body.contains("\"status\": \"success\"") || body.contains("\"status\":\"success\""));
    }

    private static String request(String statement, String mode, String contextId) {
        return request(statement, mode, contextId, null);
    }

    private static String request(String statement, String mode, String contextId, String timeout) {
        String escaped = statement.replace("\\", "\\\\").replace("\"", "\\\"");
        return "{\"statement\": \"" + escaped + "\"" + (mode != null ? ", \"mode\": \"" + mode + "\"" : "")
                + (contextId != null ? ", \"client_context_id\": \"" + contextId + "\"" : "")
                + (timeout != null ? ", \"timeout\": \"" + timeout + "\"" : "") + "}";
    }

    private static String post(String endpoint, String body) throws Exception {
        HttpPost request = new HttpPost(endpoint);
        request.setHeader("Content-Type", "application/json");
        request.setEntity(new StringEntity(body, StandardCharsets.UTF_8));
        return execute(request);
    }

    private static String execute(HttpUriRequest request) throws Exception {
        // bounded, so that a statement left waiting by a failed test cannot hang the run
        RequestConfig config = RequestConfig.custom().setSocketTimeout((int) TimeUnit.MINUTES.toMillis(2)).build();
        try (CloseableHttpClient httpClient = HttpClients.custom().setDefaultRequestConfig(config).build()) {
            try (CloseableHttpResponse response = httpClient.execute(request)) {
                return EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
            }
        }
    }
}
