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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.apache.asterix.algebra.base.ILangExtension;
import org.apache.asterix.api.common.AsterixHyracksIntegrationUtil;
import org.apache.asterix.app.message.ExecuteStatementResponseMessage;
import org.apache.asterix.app.result.ResponsePrinter;
import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.api.IRequestReference;
import org.apache.asterix.common.config.ExternalProperties;
import org.apache.asterix.hyracks.bootstrap.CCApplication;
import org.apache.asterix.translator.ExecutionPlans;
import org.apache.asterix.translator.IStatementExecutor;
import org.apache.asterix.translator.IStatementExecutor.ResultMetadata;
import org.apache.asterix.translator.ResultProperties;
import org.apache.asterix.translator.SessionOutput;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.NameValuePair;
import org.apache.http.client.entity.UrlEncodedFormEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.message.BasicNameValuePair;
import org.apache.hyracks.api.application.ICCApplication;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.http.api.IServletRequest;
import org.apache.hyracks.http.server.HttpServer;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The fields and metrics an extension statement adds to the response, as the NC reports them from the CC's answer: in
 * the response once, wherever they are printed, and kept on the request's execution state for what reads its outcome
 * afterwards. The CC's answer is made up here rather than produced by a statement, as no statement of this project's
 * own adds any.
 */
public class ResponseFieldsResponseTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final String BASE_PATH = "/test/response-fields";
    private static final String WITH_RESULT_PATH = BASE_PATH + "/with-result";
    private static final String WITHOUT_RESULT_PATH = BASE_PATH + "/without-result";
    private static final String FAILED_PATH = BASE_PATH + "/failed";
    private static final String FIELD = "added_field";
    private static final String METRIC = "addedMetric";
    /** What each path's request had on its execution state once the CC's answer was taken up. */
    private static final Map<String, Map<String, String>> KEPT = new ConcurrentHashMap<>();

    private static final AsterixHyracksIntegrationUtil INTEGRATION_UTIL = new AsterixHyracksIntegrationUtil() {
        @Override
        protected ICCApplication createCCApplication() {
            return new AnsweringCCApplication();
        }
    };

    @BeforeClass
    public static void setUp() throws Exception {
        INTEGRATION_UTIL.init(true, AsterixHyracksIntegrationUtil.DEFAULT_CONF_FILE);
    }

    @AfterClass
    public static void tearDown() throws Exception {
        INTEGRATION_UTIL.deinit(true);
    }

    /** With a result they go ahead of it, before the signature, and the footers do not print them again. */
    @Test
    public void withAResultTheFieldsComeFirstAndOnce() throws Exception {
        String body = post(WITH_RESULT_PATH);
        JsonNode response = OBJECT_MAPPER.readTree(body);

        Assert.assertEquals(body, "success", response.get("status").asText());
        Assert.assertEquals(body, 1, StringUtils.countMatches(body, "\"" + FIELD + "\""));
        Assert.assertTrue(body, body.indexOf("\"" + FIELD + "\"") < body.indexOf("\"signature\""));
        assertReported(body, response);
        Assert.assertEquals("kept although printed with the result", "\"a value\"",
                KEPT.get(WITH_RESULT_PATH).get(FIELD));
    }

    /** Without one they are footers, after the status. */
    @Test
    public void withoutAResultTheFieldsComeAfterTheStatus() throws Exception {
        String body = post(WITHOUT_RESULT_PATH);
        JsonNode response = OBJECT_MAPPER.readTree(body);

        Assert.assertEquals(body, "success", response.get("status").asText());
        Assert.assertEquals(body, 1, StringUtils.countMatches(body, "\"" + FIELD + "\""));
        Assert.assertTrue(body, body.indexOf("\"status\"") < body.indexOf("\"" + FIELD + "\""));
        assertReported(body, response);
        Assert.assertEquals("\"a value\"", KEPT.get(WITHOUT_RESULT_PATH).get(FIELD));
    }

    /** A failed request reports them too, with its error, as the statement may have something to say either way. */
    @Test
    public void aFailedRequestStillReportsTheFields() throws Exception {
        String body = post(FAILED_PATH);
        JsonNode response = OBJECT_MAPPER.readTree(body);

        Assert.assertEquals(body, "fatal", response.get("status").asText());
        Assert.assertNotNull(body, response.get("errors"));
        Assert.assertEquals(body, 1, StringUtils.countMatches(body, "\"" + FIELD + "\""));
        assertReported(body, response);
        Assert.assertEquals("\"a value\"", KEPT.get(FAILED_PATH).get(FIELD));
    }

    private static void assertReported(String body, JsonNode response) {
        Assert.assertEquals(body, "a value", response.get(FIELD).asText());
        Assert.assertTrue(body, response.get("metrics").get(METRIC).asBoolean());
    }

    private static String post(String path) throws Exception {
        List<NameValuePair> params = new ArrayList<>();
        params.add(new BasicNameValuePair("statement", "select 1;"));
        HttpPost request = new HttpPost("http://localhost:19002" + path);
        request.setEntity(new UrlEncodedFormEntity(params, StandardCharsets.UTF_8));
        try (CloseableHttpClient httpClient = HttpClients.createDefault();
                CloseableHttpResponse response = httpClient.execute(request)) {
            return IOUtils.toString(response.getEntity().getContent(), StandardCharsets.UTF_8);
        }
    }

    /** Serves the NC's query service with a made-up answer from the CC, on each of the paths above. */
    private static class AnsweringCCApplication extends CCApplication {
        @Override
        protected HttpServer setupJSONAPIServer(ExternalProperties externalProperties) throws Exception {
            HttpServer jsonAPIServer = super.setupJSONAPIServer(externalProperties);
            addServlet(jsonAPIServer, WITH_RESULT_PATH, "\t\"results\": [ 1 ]", null);
            addServlet(jsonAPIServer, WITHOUT_RESULT_PATH, "", null);
            addServlet(jsonAPIServer, FAILED_PATH, "",
                    new IllegalStateException("the statement failed after adding its field"));
            return jsonAPIServer;
        }

        private void addServlet(HttpServer server, String path, String result, Throwable error) {
            server.addServlet(new AnsweredQueryServiceServlet(server.ctx(), path, appCtx, result, error));
        }
    }

    /** The NC's query service, handed the CC's answer instead of asking the CC for it. */
    private static class AnsweredQueryServiceServlet extends NCQueryServiceServlet {

        private final String path;
        private final String result;
        private final Throwable error;

        AnsweredQueryServiceServlet(ConcurrentMap<String, Object> ctx, String path, IApplicationContext appCtx,
                String result, Throwable error) {
            super(ctx, new String[] { path }, appCtx, ILangExtension.Language.SQLPP, null, null);
            this.path = path;
            this.result = result;
            this.error = error;
        }

        @Override
        protected void executeStatement(IServletRequest request, IRequestReference requestReference,
                String statementsText, SessionOutput sessionOutput, ResultProperties resultProperties,
                IStatementExecutor.StatementProperties statementProperties, IStatementExecutor.Stats stats,
                QueryServiceRequestParameters param, RequestExecutionState executionState,
                Map<String, String> optionalParameters, Map<String, byte[]> statementParameters,
                ResponsePrinter responsePrinter, List<Warning> warnings) throws Exception {
            ResultMetadata metadata = new ResultMetadata();
            metadata.getResponseFields().put(FIELD, "\"a value\"");
            metadata.getResponseMetrics().put(METRIC, "true");
            ExecuteStatementResponseMessage responseMsg =
                    new ExecuteStatementResponseMessage(1, param.getClientContextID(), requestReference.getUuid());
            responseMsg.setMetadata(metadata);
            responseMsg.setResult(result);
            responseMsg.setStatementProperties(statementProperties);
            responseMsg.setStats(new IStatementExecutor.Stats());
            responseMsg.setExecutionPlans(new ExecutionPlans());
            responseMsg.setWarnings(List.of());
            responseMsg.setError(error);
            try {
                handleResponse(request, requestReference, responseMsg, sessionOutput, resultProperties.getDelivery(),
                        statementProperties, stats, param, executionState, responsePrinter, warnings);
            } finally {
                KEPT.put(path, Map.copyOf(executionState.getResponseFields()));
            }
        }
    }
}
