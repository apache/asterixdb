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

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.asterix.api.common.AsterixHyracksIntegrationUtil;
import org.apache.asterix.app.cc.CcApplicationContext;
import org.apache.asterix.common.cluster.IGlobalTxManager;
import org.apache.asterix.common.exceptions.ACIDException;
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
 * INSERT and UPSERT with a RETURNING clause print their result before an atomic statement commits. If the commit
 * then fails the statement is rolled back, and its response must not report records as written. A runtimets
 * fixture cannot make a commit fail, so the test puts a transaction manager that refuses to commit in the CC's
 * place.
 */
public class RolledBackReturningResponseTest {

    private static final AsterixHyracksIntegrationUtil integrationUtil = new AsterixHyracksIntegrationUtil();
    private static final String CC_QUERY_SERVICE = "http://localhost:19002/query/service";
    private static final String DATASET = "rolledback.ds";
    private static final AtomicBoolean failCommits = new AtomicBoolean();
    private static IGlobalTxManager globalTxManager;

    @BeforeClass
    public static void setUp() throws Exception {
        integrationUtil.init(true, AsterixHyracksIntegrationUtil.DEFAULT_CONF_FILE);
        CcApplicationContext appCtx = (CcApplicationContext) integrationUtil.cc.getApplicationContext();
        globalTxManager = appCtx.getGlobalTxManager();
        setGlobalTxManager(appCtx, (IGlobalTxManager) Proxy.newProxyInstance(IGlobalTxManager.class.getClassLoader(),
                new Class<?>[] { IGlobalTxManager.class }, (proxy, method, args) -> {
                    if (failCommits.get() && method.getName().equals("commitTransaction")) {
                        throw new ACIDException("commit refused");
                    }
                    try {
                        return method.invoke(globalTxManager, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                }));
        // an untyped dataset is written atomically
        assertSuccess(post("DROP DATAVERSE rolledback IF EXISTS; CREATE DATAVERSE rolledback; CREATE DATASET " + DATASET
                + " PRIMARY KEY (id: bigint);"));
    }

    @AfterClass
    public static void tearDown() throws Exception {
        setGlobalTxManager((CcApplicationContext) integrationUtil.cc.getApplicationContext(), globalTxManager);
        integrationUtil.deinit(true);
    }

    @Test
    public void committedInsertReportsWhatItWrote() throws Exception {
        String body = post("INSERT INTO " + DATASET + " AS d ([{\"id\": 1}, {\"id\": 2}]) RETURNING d.id;");
        assertSuccess(body);
        Assert.assertTrue(body, body.contains("\"mutationCount\": 2"));
    }

    @Test
    public void rolledBackInsertReportsNothingWritten() throws Exception {
        assertRolledBackStatementReportsNothingWritten(
                "INSERT INTO " + DATASET + " AS d ([{\"id\": 10}]) RETURNING d.id;", null);
    }

    @Test
    public void rolledBackDeferredUpsertReportsNothingWritten() throws Exception {
        assertRolledBackStatementReportsNothingWritten(
                "UPSERT INTO " + DATASET + " AS d ([{\"id\": 11}]) RETURNING d.id;", "deferred");
    }

    private static void assertRolledBackStatementReportsNothingWritten(String statement, String mode) throws Exception {
        String body;
        failCommits.set(true);
        try {
            body = post(statement, mode);
        } finally {
            failCommits.set(false);
        }
        Assert.assertTrue(body, body.contains("commit refused"));
        Assert.assertFalse(body, body.contains("\"mutationCount\""));
        String kept = post("SELECT VALUE COUNT(*) FROM " + DATASET + " d WHERE d.id >= 10;");
        Assert.assertTrue("the statement was not rolled back: " + kept, kept.contains("\"results\": [ 0"));
    }

    private static void setGlobalTxManager(CcApplicationContext appCtx, IGlobalTxManager manager) throws Exception {
        Field field = CcApplicationContext.class.getDeclaredField("globalTxManager");
        field.setAccessible(true);
        field.set(appCtx, manager);
    }

    private static void assertSuccess(String body) {
        Assert.assertTrue(body, body.contains("\"status\": \"success\"") || body.contains("\"status\":\"success\""));
    }

    private static String post(String statement) throws Exception {
        return post(statement, null);
    }

    private static String post(String statement, String mode) throws Exception {
        String escaped = statement.replace("\\", "\\\\").replace("\"", "\\\"");
        try (CloseableHttpClient httpClient = HttpClients.createDefault()) {
            HttpPost request = new HttpPost(CC_QUERY_SERVICE);
            request.setHeader("Content-Type", "application/json");
            request.setEntity(new StringEntity(
                    "{\"statement\": \"" + escaped + "\"" + (mode != null ? ", \"mode\": \"" + mode + "\"" : "") + "}",
                    StandardCharsets.UTF_8));
            try (CloseableHttpResponse response = httpClient.execute(request)) {
                return EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
            }
        }
    }
}
