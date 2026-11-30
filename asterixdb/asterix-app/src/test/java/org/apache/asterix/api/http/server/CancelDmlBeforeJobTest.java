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
package org.apache.asterix.api.http.server;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.AbstractOwnableSynchronizer;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.apache.asterix.api.common.AsterixHyracksIntegrationUtil;
import org.apache.asterix.app.translator.DefaultStatementExecutorFactory;
import org.apache.asterix.app.translator.QueryTranslator;
import org.apache.asterix.common.api.IClientRequest;
import org.apache.asterix.common.api.IMetadataLockManager;
import org.apache.asterix.common.api.IResponsePrinter;
import org.apache.asterix.common.context.IStorageComponentProvider;
import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.common.exceptions.ACIDException;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.common.metadata.LockList;
import org.apache.asterix.common.metadata.MetadataConstants;
import org.apache.asterix.compiler.provider.ILangCompilationProvider;
import org.apache.asterix.hyracks.bootstrap.CCApplication;
import org.apache.asterix.lang.common.base.Statement;
import org.apache.asterix.lang.common.statement.InsertStatement;
import org.apache.asterix.metadata.declared.MetadataProvider;
import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.translator.ClientRequest;
import org.apache.asterix.translator.IRequestParameters;
import org.apache.asterix.translator.IStatementExecutor;
import org.apache.asterix.translator.IStatementExecutorFactory;
import org.apache.asterix.translator.SessionOutput;
import org.apache.commons.io.IOUtils;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpDelete;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.api.application.ICCApplication;
import org.apache.hyracks.api.client.IClusterInfoCollector;
import org.apache.hyracks.api.job.JobSpecification;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A DML statement must take a cancel at every point before its job is submitted. A cancel refused there leaves the
 * statement to run once it gets its locks, long after its client has gone. While the statement waits for the
 * compilation lock or for its collection, or while it compiles, the cancel ends it at once; while it waits for its
 * dataverse, the cancel takes effect once that lock frees. Either way the statement must have no effect and leave no
 * lock held.
 */
@RunWith(Parameterized.class)
public class CancelDmlBeforeJobTest {

    private static final AsterixHyracksIntegrationUtil INTEGRATION_UTIL = new AsterixHyracksIntegrationUtil() {
        @Override
        protected ICCApplication createCCApplication() {
            return new PausingCompileCCApplication();
        }
    };
    private static final String QUERY_SERVICE = "http://localhost:19002/query/service";
    private static final String RUNNING_REQUESTS = "http://localhost:19002/admin/requests/running";
    private static final String CANCELLED = "ASX0041";
    private static final long TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(30);
    private static final ObjectMapper OM = new ObjectMapper();

    private final String statement;
    private final String dataset;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> statements() {
        return Arrays.asList(new Object[][] { { "insert", "insert into test.ds ([{\"id\": 10}]);", "ds" },
                { "upsert", "upsert into test.ds ([{\"id\": 11}]);", "ds" },
                { "insert returning", "insert into test.ds as d ([{\"id\": 12}]) returning d.id;", "ds" },
                { "delete", "delete from test.ds where id = 1;", "ds" },
                { "copy from",
                        "copy test.customers from localfs path (\"asterix_nc1://data/nontagged/customerData.json\")"
                                + " with {\"format\": \"adm\"};",
                        "customers" } });
    }

    public CancelDmlBeforeJobTest(String name, String statement, String dataset) {
        // qualified, since USE would itself wait for the dataverse
        this.statement = statement;
        this.dataset = dataset;
    }

    @BeforeClass
    public static void setUp() throws Exception {
        INTEGRATION_UTIL.init(true, AsterixHyracksIntegrationUtil.DEFAULT_CONF_FILE);
        // datasets declared without a type are atomic, the kind a statement waits for exclusively
        String response = post(
                "drop dataverse test if exists; create dataverse test; use test;"
                        + " create dataset ds primary key (id: int); create dataset customers primary key (cid: int);",
                null);
        Assert.assertTrue("setup failed: " + response, response.contains("\"success\""));
    }

    @AfterClass
    public static void tearDown() throws Exception {
        INTEGRATION_UTIL.deinit(true);
    }

    @Before
    public void resetData() {
        String response = post("use test; delete from ds; insert into ds ([{\"id\": 1}, {\"id\": 2}, {\"id\": 3}]);"
                + " delete from customers;", null);
        Assert.assertTrue("resetting the data failed: " + response, response.contains("\"success\""));
    }

    @Test
    public void cancelWhileWaitingForTheCollection() throws Exception {
        LockList locks = new LockList();
        lockManager().acquireDatasetExclusiveModificationLock(locks, MetadataConstants.DEFAULT_DATABASE, test(),
                dataset);
        Request request;
        try {
            request = submit();
            awaitBlocked(request.clientContextId);
            Assert.assertEquals("a statement waiting for its collection must accept a cancel", 200,
                    cancel(request.clientContextId));
            request.thread.join(TIMEOUT_MILLIS);
            Assert.assertFalse("the cancelled statement kept waiting for the collection", request.thread.isAlive());
        } finally {
            locks.unlock();
        }
        assertCancelledWithoutEffect(request);
    }

    @Test
    public void cancelWhileWaitingForTheCompilationLock() throws Exception {
        ReentrantReadWriteLock compilationLock = appCtx().getCompilationLock();
        compilationLock.writeLock().lock();
        Request request;
        try {
            request = submit();
            awaitBlocked(request.clientContextId);
            Assert.assertEquals("a statement waiting for the compilation lock must accept a cancel", 200,
                    cancel(request.clientContextId));
            request.thread.join(TIMEOUT_MILLIS);
            Assert.assertFalse("the cancelled statement kept waiting for the compilation lock",
                    request.thread.isAlive());
        } finally {
            compilationLock.writeLock().unlock();
        }
        assertCancelledWithoutEffect(request);
    }

    @Test
    public void cancelAcceptedWhileWaitingForTheDataverse() throws Exception {
        LockList locks = new LockList();
        lockManager().acquireDataverseWriteLock(locks, MetadataConstants.DEFAULT_DATABASE, test());
        Request request;
        try {
            request = submit();
            awaitBlocked(request.clientContextId);
            Assert.assertEquals("a statement waiting for its dataverse must accept a cancel", 200,
                    cancel(request.clientContextId));
        } finally {
            // the dataverse wait is not interruptible, so the cancel takes effect only once the lock frees
            locks.unlock();
        }
        request.thread.join(TIMEOUT_MILLIS);
        assertCancelledWithoutEffect(request);
    }

    @Test
    public void cancelWhileCompiling() throws Exception {
        PausingQueryTranslator.arm();
        Request request;
        try {
            request = submit();
            Assert.assertTrue("the statement never reached its compilation",
                    PausingQueryTranslator.compiling.await(60, TimeUnit.SECONDS));
            Assert.assertEquals("a statement being compiled must accept a cancel", 200,
                    cancel(request.clientContextId));
            request.thread.join(TIMEOUT_MILLIS);
        } finally {
            PausingQueryTranslator.disarm();
        }
        assertCancelledWithoutEffect(request);
    }

    private void assertCancelledWithoutEffect(Request request) throws Exception {
        Assert.assertFalse("the cancelled statement never finished", request.thread.isAlive());
        Assert.assertTrue("expected the cancellation to be reported in: " + request.response.get(),
                request.response.get().contains(CANCELLED));
        Assert.assertEquals("the cancelled statement changed ds", "[3]", results("select value count(*) from ds;"));
        Assert.assertEquals("the cancelled statement changed customers", "[0]",
                results("select value count(*) from customers;"));
        assertLocksFree();
    }

    /** Takes every lock the statement took in write mode, which only succeeds if no read hold of it is left. */
    private static void assertLocksFree() throws Exception {
        IMetadataLockManager lockManager = lockManager();
        String database = MetadataConstants.DEFAULT_DATABASE;
        assertAcquirable("the database lock", locks -> lockManager.acquireDatabaseWriteLock(locks, database));
        assertAcquirable("the dataverse lock", locks -> lockManager.acquireDataverseWriteLock(locks, database, test()));
        for (String dataset : List.of("ds", "customers")) {
            assertAcquirable("the lock on " + dataset,
                    locks -> lockManager.acquireDatasetWriteLock(locks, database, test(), dataset));
        }
        assertAcquirable("the compilation lock", locks -> {
            appCtx().getCompilationLock().writeLock().lock();
            appCtx().getCompilationLock().writeLock().unlock();
        });
    }

    private static void assertAcquirable(String lock, LockAction acquire) throws InterruptedException {
        AtomicReference<Exception> failure = new AtomicReference<>();
        Thread taker = new Thread(() -> {
            LockList locks = new LockList();
            try {
                acquire.run(locks);
            } catch (Exception e) {
                failure.set(e);
            } finally {
                locks.unlock();
            }
        });
        taker.setDaemon(true);
        taker.start();
        taker.join(TIMEOUT_MILLIS);
        Assert.assertFalse("the cancelled statement left " + lock + " held", taker.isAlive());
        Assert.assertNull("taking " + lock + " failed", failure.get());
    }

    private Request submit() {
        String clientContextId = UUID.randomUUID().toString();
        AtomicReference<String> response = new AtomicReference<>("the statement never answered");
        Thread thread = new Thread(() -> response.set(post(statement, clientContextId)));
        thread.start();
        return new Request(clientContextId, thread, response);
    }

    private static void awaitBlocked(String clientContextId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            IClientRequest request = appCtx().getRequestTracker().getByClientContextId(clientContextId);
            Thread executor = request instanceof ClientRequest ? ((ClientRequest) request).getExecutor() : null;
            // parked on a java.util.concurrent lock, not in some other wait; which synchronizer class varies by JDK
            if (executor != null && LockSupport.getBlocker(executor) instanceof AbstractOwnableSynchronizer) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
        Assert.fail("the statement never blocked on its locks");
    }

    private static String results(String query) throws Exception {
        String response = post("use test; " + query, null);
        return OM.readTree(response).path("results").toString();
    }

    private static String post(String statement, String clientContextId) {
        // bounded, so that a lock leaked by one case fails the cases after it instead of hanging them
        RequestConfig config = RequestConfig.custom().setSocketTimeout((int) TimeUnit.MINUTES.toMillis(2)).build();
        try (CloseableHttpClient httpClient = HttpClients.custom().setDefaultRequestConfig(config).build()) {
            HttpPost httpPost = new HttpPost(QUERY_SERVICE);
            StringBuilder body =
                    new StringBuilder("{\"statement\": \"").append(statement.replace("\"", "\\\"")).append("\"");
            if (clientContextId != null) {
                body.append(", \"client_context_id\": \"").append(clientContextId).append('"');
            }
            httpPost.setEntity(new StringEntity(body.append('}').toString(), StandardCharsets.UTF_8));
            httpPost.setHeader("Content-Type", "application/json");
            try (CloseableHttpResponse httpResponse = httpClient.execute(httpPost)) {
                return IOUtils.toString(httpResponse.getEntity().getContent(), StandardCharsets.UTF_8);
            }
        } catch (Exception e) {
            return "the request failed outright: " + e;
        }
    }

    private static int cancel(String clientContextId) throws Exception {
        try (CloseableHttpClient httpClient = HttpClients.createDefault()) {
            HttpDelete delete = new HttpDelete(RUNNING_REQUESTS + "?client_context_id=" + clientContextId);
            try (CloseableHttpResponse httpResponse = httpClient.execute(delete)) {
                return httpResponse.getStatusLine().getStatusCode();
            }
        }
    }

    private static ICcApplicationContext appCtx() {
        return (ICcApplicationContext) INTEGRATION_UTIL.cc.getApplicationContext();
    }

    private static IMetadataLockManager lockManager() {
        return appCtx().getMetadataLockManager();
    }

    private static DataverseName test() throws AlgebricksException {
        return DataverseName.createSinglePartName("test");
    }

    private interface LockAction {
        void run(LockList locks) throws Exception;
    }

    private record Request(String clientContextId, Thread thread, AtomicReference<String> response) {
    }

    /** Holds the next DML statement in its compilation, inside its metadata transaction, until it is cancelled. */
    public static class PausingQueryTranslator extends QueryTranslator {

        private static final AtomicBoolean armed = new AtomicBoolean();
        static volatile CountDownLatch compiling = new CountDownLatch(1);
        private static volatile CountDownLatch resumed = new CountDownLatch(1);

        public PausingQueryTranslator(ICcApplicationContext appCtx, List<Statement> statements, SessionOutput output,
                ILangCompilationProvider compilationProvider, ExecutorService executorService,
                IResponsePrinter responsePrinter) {
            super(appCtx, statements, output, compilationProvider, executorService, responsePrinter);
        }

        static void arm() {
            compiling = new CountDownLatch(1);
            resumed = new CountDownLatch(1);
            armed.set(true);
        }

        static void disarm() {
            armed.set(false);
            resumed.countDown();
        }

        // INSERT and UPSERT compile here
        @Override
        protected JobSpecification rewriteCompileInsertUpsert(IClusterInfoCollector clusterInfoCollector,
                MetadataProvider metadataProvider, InsertStatement insertUpsert, Map<String, IAObject> stmtParams,
                IRequestParameters reqParams) throws AlgebricksException, ACIDException {
            JobSpecification jobSpec = super.rewriteCompileInsertUpsert(clusterInfoCollector, metadataProvider,
                    insertUpsert, stmtParams, reqParams);
            pauseIfArmed();
            return jobSpec;
        }

        // DELETE and COPY FROM call this once compiled, before committing their metadata transaction
        @Override
        protected void afterCompile() {
            super.afterCompile();
            pauseIfArmed();
        }

        private static void pauseIfArmed() {
            if (!armed.compareAndSet(true, false)) {
                return;
            }
            compiling.countDown();
            try {
                resumed.await(60, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                // as an interruptible call inside the compiler would fail when the cancel lands
                throw new IllegalStateException(e);
            }
        }
    }

    /** Serves the cluster with a statement executor that can hold a statement in its compilation. */
    private static class PausingCompileCCApplication extends CCApplication {
        @Override
        public IStatementExecutorFactory getStatementExecutorFactory() {
            return new DefaultStatementExecutorFactory(ccServiceCtx.getControllerService().getExecutor()) {
                @Override
                public IStatementExecutor create(ICcApplicationContext appCtx, List<Statement> statements,
                        SessionOutput output, ILangCompilationProvider compilationProvider,
                        IStorageComponentProvider storageComponentProvider, IResponsePrinter responsePrinter) {
                    return new PausingQueryTranslator(appCtx, statements, output, compilationProvider, executorService,
                            responsePrinter);
                }
            };
        }
    }
}
