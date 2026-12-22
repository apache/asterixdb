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

import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.common.functions.HttpEndpoint;
import org.apache.http.HttpHeaders;
import org.apache.http.HttpStatus;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.protocol.HttpClientContext;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.util.ExceptionUtils;

/**
 * Finds out whether an endpoint's server can be reached and takes the endpoint's credentials, without calling a
 * function on it: at most a token request and one {@code GET}, whose response body is not read. A request the client's
 * egress policy refuses is not sent, and is reported as undetermined rather than as a failure of the endpoint.
 */
public final class HttpEndpointProbe {

    /** Getting a token for the endpoint's OAuth client. */
    public static final String STAGE_TOKEN = "token";
    /** Reaching the server: resolving its name, connecting, the TLS handshake, and getting any response at all. */
    public static final String STAGE_CONNECT = "connect";
    /** Whether the server took the credentials sent with the request. */
    public static final String STAGE_AUTHENTICATE = "authenticate";

    // a token response is a small JSON object
    private static final int MAX_TOKEN_RESPONSE_SIZE = 64 * 1024;
    private static final String PLACEHOLDER_START = "{";

    /**
     * Receives what a probe found, a stage at a time and in the order the stages were tried.
     */
    public interface IReport {

        void passed(String stage, String detail);

        void failed(String stage, HyracksDataException error);

        /**
         * The stage could not be decided either way, as when the request was not allowed to be sent or the response
         * says nothing about the credentials.
         */
        void undetermined(String stage, String detail);
    }

    private HttpEndpointProbe() {
    }

    /**
     * @param client the client the endpoint's functions are called with, whose egress policy the probe is held to
     * @param endpoint the endpoint whose headers, certificates and OAuth client the requests use
     * @param url the URL to send the {@code GET} to, which need not be the endpoint's own, or {@code null} to only
     *        get a token
     * @param timeoutSeconds bounds the whole probe
     */
    public static void probe(CloseableHttpClient client, HttpEndpoint endpoint, String url, int timeoutSeconds,
            IReport report) {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        String token = null;
        if (endpoint.getOAuthClient() != null) {
            try {
                token = new HttpFunctionTokenSource(endpoint.getOAuthClient(), endpoint.getCertificate(), client, null,
                        timeoutSeconds, MAX_TOKEN_RESPONSE_SIZE).refresh(deadlineNanos).value();
                report.passed(STAGE_TOKEN, "the token endpoint issued a token");
            } catch (HyracksDataException e) {
                report(report, STAGE_TOKEN, e);
                return;
            }
        }
        if (url == null) {
            return;
        }
        if (url.contains(PLACEHOLDER_START)) {
            report.undetermined(STAGE_CONNECT, "the URL has parameters that only a call fills in");
            return;
        }
        String displayUrl = HttpFunctionUrlTemplate.toDisplayUrl(url);
        HttpGet request;
        HttpClientContext context;
        try {
            request = new HttpGet(url);
            context = HttpFunctionConnectionManager.createContext(endpoint.getCertificate(), null);
        } catch (IllegalArgumentException e) {
            report.failed(STAGE_CONNECT, new RuntimeDataException(ErrorCode.EXTERNAL_HTTP_FUNCTION_INVALID_URL,
                    displayUrl, ExceptionUtils.getMessageOrToString(e)));
            return;
        } catch (HyracksDataException e) {
            report.failed(STAGE_CONNECT, e);
            return;
        }
        request.setConfig(HttpFunctionConnectionManager.createRequestConfig(timeoutSeconds));
        for (Map.Entry<String, String> header : endpoint.getHeaders().entrySet()) {
            request.setHeader(header.getKey(), header.getValue());
        }
        if (token != null) {
            request.setHeader(HttpHeaders.AUTHORIZATION, HttpAuthorization.bearer(token));
        }
        boolean credentials = request.containsHeader(HttpHeaders.AUTHORIZATION);
        int[] status = new int[1];
        try {
            HttpFunctionConnectionManager.execute(client, request, context, deadlineNanos, response -> {
                status[0] = response.getStatusLine().getStatusCode();
                // the status is all that is wanted: without this the client reads the body to its end
                request.abort();
                return null;
            }, null, displayUrl, timeoutSeconds);
        } catch (HyracksDataException e) {
            if (status[0] == 0) {
                report(report, STAGE_CONNECT, e);
                return;
            }
            // the abort, once the status was in hand
        }
        report.passed(STAGE_CONNECT, displayUrl + " answered with status " + status[0]);
        if (status[0] == HttpStatus.SC_UNAUTHORIZED || status[0] == HttpStatus.SC_FORBIDDEN
                || status[0] == HttpStatus.SC_PROXY_AUTHENTICATION_REQUIRED) {
            report.failed(STAGE_AUTHENTICATE,
                    new RuntimeDataException(ErrorCode.EXTERNAL_HTTP_FUNCTION_HTTP_ERROR, displayUrl, status[0]));
        } else if (status[0] < HttpStatus.SC_OK || status[0] >= HttpStatus.SC_MULTIPLE_CHOICES) {
            // a redirect is not followed, and a missing page or a refused method is often decided before the
            // credentials are looked at
            report.undetermined(STAGE_AUTHENTICATE,
                    "status " + status[0] + " to a GET does not show whether the credentials are accepted");
        } else if (credentials) {
            report.passed(STAGE_AUTHENTICATE, "the request was accepted with the credentials");
        }
    }

    private static void report(IReport report, String stage, HyracksDataException error) {
        if (HttpFunctionConnectionManager.isEgressRefusal(error)) {
            report.undetermined(stage, "not sent: " + ExceptionUtils.getMessageOrToString(error));
        } else {
            report.failed(stage, error);
        }
    }
}
