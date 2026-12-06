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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.asterix.api.common.AsterixHyracksIntegrationUtil;
import org.apache.asterix.test.common.TestHelper;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.util.EntityUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * AsterixDB's endpoints report a request as a whole however many statements it carries - see
 * {@code NCQueryServiceServlet#useMultiStatementResponse}. These tests pin that on the CC and on an NC, which a
 * runtimets fixture cannot: a flat response carrying two queries repeats {@code signature}, and its JSON reader
 * rejects duplicate keys.
 */
public class MultiStatementResponseTest {

    private static final AsterixHyracksIntegrationUtil integrationUtil = new AsterixHyracksIntegrationUtil();
    private static final String CC_QUERY_SERVICE = "http://localhost:19002/query/service";
    private static final String NC = "http://localhost:19004";
    private static final String NC_QUERY_SERVICE = NC + "/query/service";
    private static final String TWO_STATEMENTS = "select 1; select 2;";
    private static final Pattern HANDLE = Pattern.compile("\"handle\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern NON_ZERO_COMPILE_TIME = Pattern.compile("\"compileTime\"\\s*:\\s*\"(?!0ns\")");

    @BeforeClass
    public static void setUp() throws Exception {
        integrationUtil.init(true, AsterixHyracksIntegrationUtil.DEFAULT_CONF_FILE);
    }

    @AfterClass
    public static void tearDown() throws Exception {
        integrationUtil.deinit(true);
    }

    @Test
    public void twoStatementsAreOneResponseOnCc() throws Exception {
        assertOneFlatResponseForTwoStatements(CC_QUERY_SERVICE);
    }

    @Test
    public void twoStatementsAreOneResponseOnNc() throws Exception {
        assertOneFlatResponseForTwoStatements(NC_QUERY_SERVICE);
    }

    /**
     * Both statements run, in order, into one response: their results, one {@code status} and one {@code metrics}
     * counting the rows of the request. No {@code statements} array.
     */
    private void assertOneFlatResponseForTwoStatements(String endpoint) throws Exception {
        Response response = post(endpoint, "{\"statement\": \"" + TWO_STATEMENTS + "\", \"multi-statement\": true}");
        Assert.assertEquals(response.body(), 200, response.statusCode());
        Assert.assertFalse("expected no statements array in: " + response.body(),
                response.body().contains("\"statements\""));
        Assert.assertTrue("expected the first statement's rows in: " + response.body(),
                response.body().contains("{\"$1\":1}"));
        Assert.assertTrue("expected the second statement's rows in: " + response.body(),
                response.body().contains("{\"$1\":2}"));
        Assert.assertEquals("expected the first statement's results: " + response.body(), 1,
                StringUtils.countMatches(response.body(), "\"results\""));
        Assert.assertEquals(
                "expected the second statement's results, named as the response has always"
                        + " named a second result set: " + response.body(),
                1, StringUtils.countMatches(response.body(), "\"results-0\""));
        Assert.assertEquals("expected one status for the request: " + response.body(), 1,
                StringUtils.countMatches(response.body(), "\"status\""));
        Assert.assertEquals("expected one metrics for the request: " + response.body(), 1,
                StringUtils.countMatches(response.body(), "\"metrics\""));
        Assert.assertTrue("expected the rows of both statements to be counted: " + response.body(),
                response.body().contains("\"resultCount\": 2"));
    }

    @Test
    public void profiledStatementDoesNotReportThePreviousPlanOnCc() throws Exception {
        assertNoPlanOfThePreviousStatement(CC_QUERY_SERVICE);
    }

    @Test
    public void profiledStatementDoesNotReportThePreviousPlanOnNc() throws Exception {
        assertNoPlanOfThePreviousStatement(NC_QUERY_SERVICE);
    }

    /**
     * A profiled statement has its plan annotated with its job's timings. The query here asks for no plan, so it
     * has none to annotate, and must not get the one the EXPLAIN before it left behind.
     */
    private void assertNoPlanOfThePreviousStatement(String endpoint) throws Exception {
        Response response = post(endpoint, "{\"statement\": \"explain select value 1; select value 2;\","
                + " \"multi-statement\": true, \"profile\": \"timings\"}");
        Assert.assertEquals(response.body(), 200, response.statusCode());
        Assert.assertTrue("expected the query to be profiled in: " + response.body(),
                response.body().contains("\"profile\""));
        Assert.assertFalse("expected no plan for the query in: " + response.body(),
                response.body().contains("\"optimizedLogicalPlan\""));
    }

    /** A request whose statements produce no output still reports its status and metrics. */
    @Test
    public void statementWithoutOutputStillReportsStatus() throws Exception {
        Response response = post(CC_QUERY_SERVICE, "{\"statement\": \"use Default;\", \"multi-statement\": true}");
        Assert.assertEquals(response.body(), 200, response.statusCode());
        Assert.assertTrue("expected a status in: " + response.body(),
                response.body().contains("\"status\": \"success\""));
        Assert.assertTrue("expected metrics in: " + response.body(), response.body().contains("\"metrics\""));
    }

    /**
     * A warning is reported by the request that carried it: the engine attributes warnings per statement, and a
     * response reporting the request as a whole must still report them.
     */
    @Test
    public void warningsOfEveryStatementAreReported() throws Exception {
        String statements = "select 1; select /*+ nosuchhint */ 2;";
        // none are reported by default
        Response response = post(CC_QUERY_SERVICE,
                "{\"statement\": \"" + statements + "\", \"multi-statement\": true, \"max-warnings\": 5}");
        Assert.assertEquals(response.body(), 200, response.statusCode());
        Assert.assertTrue("expected the second statement's warning in: " + response.body(),
                response.body().contains("Unexpected hint: nosuchhint"));
        Assert.assertTrue("expected the warning to be counted for the request: " + response.body(),
                response.body().contains("\"warningCount\": 1"));
    }

    /**
     * Async answers with a handle before the statement has run, so several statements are rejected (see the
     * api/multi-statement fixtures). Deferred runs them in order, so it stays supported: one handle per statement.
     */
    @Test
    public void deferredSupportedForMultipleStatements() throws Exception {
        Response response = post(CC_QUERY_SERVICE,
                "{\"statement\": \"" + TWO_STATEMENTS + "\", \"multi-statement\": true, \"mode\": \"deferred\"}");
        Assert.assertEquals(response.body(), 200, response.statusCode());
        Assert.assertTrue("expected a handle per statement in: " + response.body(),
                StringUtils.countMatches(response.body(), "\"handle\"") == 2);
    }

    /**
     * Every job of a request is its own, so a handle fetches whichever statement it names. The last is
     * fetched first: the request used to know only its last job, and sweeping that one dropped the whole
     * record, so the first handle answered 404 twice over.
     */
    @Test
    public void everyDeferredHandleOfARequestFetches() throws Exception {
        // include-host puts the request id in the handle, which is what the job is checked against
        Response response = post(NC_QUERY_SERVICE, "{\"statement\": \"" + TWO_STATEMENTS
                + "\", \"multi-statement\": true, \"mode\": \"deferred\", \"include-host\": false}");
        Assert.assertEquals(response.body(), 200, response.statusCode());
        List<String> handles = handlesOf(response.body());
        Assert.assertEquals("expected a handle per statement in: " + response.body(), 2, handles.size());
        Response second = get(handles.get(1));
        Assert.assertEquals(second.body(), 200, second.statusCode());
        Assert.assertTrue("expected the second statement's rows in: " + second.body(),
                second.body().contains("{\"$1\":2}"));
        Response first = get(handles.get(0));
        Assert.assertEquals(first.body(), 200, first.statusCode());
        Assert.assertTrue("expected the first statement's rows in: " + first.body(),
                first.body().contains("{\"$1\":1}"));
    }

    /**
     * A request that fails on an NC still says what it did until then: the CC's answer carries the statistics
     * whether or not the request succeeded.
     */
    @Test
    public void requestFailingOnNcReportsItsStatistics() throws Exception {
        Response setUp = post(CC_QUERY_SERVICE, "{\"statement\": \"drop dataverse failedstats if exists;"
                + " create dataverse failedstats; create dataset failedstats.ds primary key (id: bigint);\"}");
        Assert.assertEquals(setUp.body(), 200, setUp.statusCode());
        try {
            // the second statement fails on a duplicate key
            Response response = post(NC_QUERY_SERVICE,
                    "{\"statement\": \"insert into failedstats.ds ([{\\\"id\\\": 1}]);"
                            + " insert into failedstats.ds ([{\\\"id\\\": 2}, {\\\"id\\\": 2}]);\","
                            + " \"multi-statement\": true}");
            Assert.assertTrue("expected a duplicate key failure in: " + response.body(),
                    response.body().contains("HYR0033"));
            Assert.assertTrue("expected the compile time of the statements in: " + response.body(),
                    NON_ZERO_COMPILE_TIME.matcher(response.body()).find());
        } finally {
            post(CC_QUERY_SERVICE, "{\"statement\": \"drop dataverse failedstats if exists;\"}");
        }
    }

    /** The flat response repeats the handle field, which a JSON object cannot hold. */
    private static List<String> handlesOf(String body) {
        List<String> handles = new ArrayList<>();
        Matcher matcher = HANDLE.matcher(body);
        while (matcher.find()) {
            handles.add(matcher.group(1));
        }
        return handles;
    }

    private static Response get(String handle) throws IOException {
        try (CloseableHttpClient httpClient = TestHelper.createAuthenticatedHttpClient()) {
            try (CloseableHttpResponse response =
                    httpClient.execute(new HttpGet(handle.startsWith("http") ? handle : NC + handle))) {
                return new Response(response.getStatusLine().getStatusCode(),
                        EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8));
            }
        }
    }

    private static Response post(String endpoint, String body) throws IOException {
        try (CloseableHttpClient httpClient = TestHelper.createAuthenticatedHttpClient()) {
            HttpPost request = new HttpPost(endpoint);
            request.setHeader("Content-Type", "application/json");
            request.setEntity(new StringEntity(body, StandardCharsets.UTF_8));
            try (CloseableHttpResponse response = httpClient.execute(request)) {
                return new Response(response.getStatusLine().getStatusCode(),
                        EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8));
            }
        }
    }

    private record Response(int statusCode, String body) {
    }
}
