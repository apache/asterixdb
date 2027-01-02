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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.Map;

import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.common.functions.HttpEndpoint;
import org.apache.asterix.common.functions.HttpFunctionStats.Counter;
import org.apache.asterix.common.functions.HttpOAuthClient;
import org.apache.http.Header;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.junit.Test;

public class ExternalScalarHttpFunctionEvaluatorTest {

    private static final String SECRET = "sk-do-not-show";

    @Test
    public void endpointHeaderWinsWhateverTheCase() throws HyracksDataException {
        Header[] headers = ExternalScalarHttpFunctionEvaluator.mergeHeaders(Map.of("Authorization", "Bearer a"),
                Map.of(), "{\"authorization\": \"Bearer b\", \"X-Trace\": \"1\"}", null);
        assertEquals(2, headers.length);
        assertEquals("Bearer a", headers[0].getValue());
        assertEquals("1", headers[1].getValue());
    }

    @Test
    public void requestHeaderWinsOverFunctionHeader() throws HyracksDataException {
        Header[] headers = ExternalScalarHttpFunctionEvaluator.mergeHeaders(Map.of(), Map.of("X-Trace", "query"),
                "{\"x-trace\": \"function\"}", null);
        assertEquals(1, headers.length);
        assertEquals("query", headers[0].getValue());
    }

    @Test
    public void unreadableHeadersAreAnInvalidOptionThatShowsNoValue() {
        try {
            ExternalScalarHttpFunctionEvaluator.mergeHeaders(Map.of(), Map.of(),
                    "{\"x-api-key\": [\"" + SECRET + "\"]}", null);
            fail("expected the headers to be refused");
        } catch (HyracksDataException e) {
            assertEquals(ErrorCode.EXTERNAL_HTTP_FUNCTION_INVALID_OPTION.intValue(), e.getErrorCode());
            assertFalse(e.getMessage(), e.getMessage().contains(SECRET));
            assertNull(e.getCause());
        }
    }

    @Test
    public void callsAreCountedAsUnencryptedOnlyWithCredentialsOrHeadersOverHttp() throws HyracksDataException {
        HttpOAuthClient oauth = new HttpOAuthClient("https://auth.example.com/token", "id", "secret", null);
        Map<String, String> key = Map.of("X-Api-Key", "k");
        String functionKey = "{\"X-Api-Key\": \"k\"}";
        HttpEndpoint noSecrets = new HttpEndpoint("http://api.example.com", Map.of(), null, null);
        assertTrue(sendsSecretsUnencrypted(new HttpEndpoint("http://api.example.com", key, null, null), null));
        assertTrue(sendsSecretsUnencrypted(new HttpEndpoint("http://api.example.com", Map.of(), null, oauth), null));
        assertTrue(sendsSecretsUnencrypted(noSecrets, functionKey));
        assertFalse(sendsSecretsUnencrypted(noSecrets, null));
        assertFalse(sendsSecretsUnencrypted(noSecrets, "{}"));
        assertFalse(
                sendsSecretsUnencrypted(new HttpEndpoint("HTTPS://api.example.com", key, null, oauth), functionKey));
    }

    private static boolean sendsSecretsUnencrypted(HttpEndpoint endpoint, String functionHeaders)
            throws HyracksDataException {
        Map<String, String> requestHeaders = Map.of("X-Trace", "query");
        Header[] headers = ExternalScalarHttpFunctionEvaluator.mergeHeaders(endpoint.getHeaders(), requestHeaders,
                functionHeaders, null);
        return ExternalScalarHttpFunctionEvaluator.sendsSecretsUnencrypted(endpoint, headers, requestHeaders);
    }

    @Test
    public void failuresAreCountedByKind() {
        assertEquals(Counter.FAILED_STATUS, ExternalScalarHttpFunctionEvaluator
                .getFailureCounter(new RuntimeDataException(ErrorCode.EXTERNAL_HTTP_FUNCTION_HTTP_ERROR, "u", 500)));
        assertEquals(Counter.FAILED_TIMEOUT, ExternalScalarHttpFunctionEvaluator
                .getFailureCounter(new RuntimeDataException(ErrorCode.EXTERNAL_HTTP_FUNCTION_TIMEOUT, "u", 5)));
        assertEquals(Counter.FAILED_OTHER, ExternalScalarHttpFunctionEvaluator.getFailureCounter(
                new RuntimeDataException(ErrorCode.EXTERNAL_HTTP_FUNCTION_INVALID_OPTION, "o", "v")));
        assertEquals(Counter.FAILED_OTHER, ExternalScalarHttpFunctionEvaluator.getFailureCounter(
                new RuntimeDataException(ErrorCode.EXTERNAL_HTTP_FUNCTION_REQUEST_FAILED, "u", "e")));
        // a code no kind maps, as an endpoint resolver can raise, is not taken for a refusal
        assertEquals(Counter.FAILED_OTHER, ExternalScalarHttpFunctionEvaluator
                .getFailureCounter(new RuntimeDataException(ErrorCode.ILLEGAL_STATE, "unresolved")));
        // the egress policy's refusal counts as one whatever its code, even one of the call's own
        assertEquals(Counter.FAILED_BLOCKED, ExternalScalarHttpFunctionEvaluator.getFailureCounter(
                HttpFunctionConnectionManager.markRefusal(new RuntimeDataException(ErrorCode.ILLEGAL_STATE, "no"))));
        assertEquals(Counter.FAILED_BLOCKED,
                ExternalScalarHttpFunctionEvaluator.getFailureCounter(HttpFunctionConnectionManager
                        .markRefusal(new RuntimeDataException(ErrorCode.EXTERNAL_HTTP_FUNCTION_HTTP_ERROR, "u", 403))));
        assertEquals(Counter.FAILED_OTHER,
                ExternalScalarHttpFunctionEvaluator.getFailureCounter(HyracksDataException.create(new Exception())));
        assertEquals(Counter.FAILED_OTHER,
                ExternalScalarHttpFunctionEvaluator.getFailureCounter(new IllegalStateException()));
    }
}
