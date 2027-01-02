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
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.asterix.api.common.AsterixHyracksIntegrationUtil;
import org.apache.asterix.app.result.ResultHandle;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.apache.hyracks.control.cc.ClusterControllerService;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * The CC keeps only the last {@code jobHistorySize} jobs to finish, and an async request for longer than that. The
 * status of a request that failed before it had a result takes its metrics from the job, so these tests ask for it
 * after the job is gone.
 */
public class EvictedJobStatusTest {

    private static final AsterixHyracksIntegrationUtil integrationUtil = new AsterixHyracksIntegrationUtil();
    private static final String CC = "http://localhost:19002";
    private static final String NC = "http://localhost:19004";
    private static final String QUERY_SERVICE = "/query/service";
    private static final String STATUS_PATH = QUERY_SERVICE + "/status/";
    // the sleep keeps the failure out of constant folding, so that it is the job that fails
    private static final String FAILING_QUERY =
            "set `import-private-functions` `true`;" + " select value inject_failure(sleep(\\\"result\\\", 1), true);";
    private static final Pattern HANDLE = Pattern.compile("\"handle\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern STATUS = Pattern.compile("\"status\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern ERRORS = Pattern.compile("\"errors\"\\s*:\\s*(\\[.*?\\])", Pattern.DOTALL);
    private static final Pattern COMPILE_TIME = Pattern.compile("\"compileTime\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern QUEUE_WAIT_TIME = Pattern.compile("\"queueWaitTime\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern CREATED_AT = Pattern.compile("\"createdAt\"\\s*:\\s*\"?([^\",}\\s]+)");

    @BeforeClass
    public static void setUp() throws Exception {
        integrationUtil.init(true, AsterixHyracksIntegrationUtil.DEFAULT_CONF_FILE);
    }

    @AfterClass
    public static void tearDown() throws Exception {
        integrationUtil.deinit(true);
    }

    @Test
    public void failedRequestOnCc() throws Exception {
        assertStatusOutlivesJob(CC);
    }

    @Test
    public void failedRequestOnNc() throws Exception {
        assertStatusOutlivesJob(NC);
    }

    private static void assertStatusOutlivesJob(String node) throws Exception {
        String handle = find(HANDLE,
                post(node, "{\"statement\": \"" + FAILING_QUERY + "\", \"mode\": \"async\", \"include-host\": false}"));
        String before = awaitFailure(node + handle);
        ClusterControllerService ccs = integrationUtil.cc;
        ResultHandle resultHandle = ResultHandle.parse(handle.substring(STATUS_PATH.length()));
        for (int i = 0; i <= ccs.getCCConfig().getJobHistorySize(); i++) {
            Assert.assertEquals("success", find(STATUS, post(node, "{\"statement\": \"select value 1;\"}")));
        }
        Assert.assertNull("expected the job to be gone", ccs.getJobManager().get(resultHandle.getJobId()));

        String after = get(node + handle);
        Assert.assertEquals(after, "failed", find(STATUS, after));
        Assert.assertEquals(find(ERRORS, before), find(ERRORS, after));
        // what the request itself recorded is still reported, and what only the job knew is not
        Assert.assertEquals(find(CREATED_AT, before), find(CREATED_AT, after));
        Assert.assertEquals(find(COMPILE_TIME, before), find(COMPILE_TIME, after));
        Assert.assertEquals(after, "0ns", find(QUEUE_WAIT_TIME, after));
    }

    private static String awaitFailure(String uri) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
        String body = get(uri);
        while (!"failed".equals(find(STATUS, body))) {
            Assert.assertTrue("still not failed: " + body, System.nanoTime() < deadline);
            Thread.sleep(100);
            body = get(uri);
        }
        return body;
    }

    private static String find(Pattern pattern, String body) {
        Matcher matcher = pattern.matcher(body);
        Assert.assertTrue("no " + pattern + " in " + body, matcher.find());
        return matcher.group(1);
    }

    private static String post(String node, String body) throws Exception {
        HttpPost request = new HttpPost(node + QUERY_SERVICE);
        request.setHeader("Content-Type", "application/json");
        request.setEntity(new StringEntity(body, StandardCharsets.UTF_8));
        return execute(request);
    }

    private static String get(String uri) throws Exception {
        return execute(new HttpGet(uri));
    }

    private static String execute(HttpUriRequest request) throws Exception {
        // bounded, so that a request that is never answered cannot hang the run
        RequestConfig config = RequestConfig.custom().setSocketTimeout((int) TimeUnit.MINUTES.toMillis(1)).build();
        try (CloseableHttpClient httpClient = HttpClients.custom().setDefaultRequestConfig(config).build();
                CloseableHttpResponse response = httpClient.execute(request)) {
            String body = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
            Assert.assertEquals(body, 200, response.getStatusLine().getStatusCode());
            return body;
        }
    }
}
