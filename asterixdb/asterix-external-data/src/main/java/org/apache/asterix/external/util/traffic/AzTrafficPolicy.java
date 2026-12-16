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
package org.apache.asterix.external.util.traffic;

import org.apache.hyracks.api.network.TrafficCounter;

import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpPipelineCallContext;
import com.azure.core.http.HttpPipelineNextPolicy;
import com.azure.core.http.HttpPipelineNextSyncPolicy;
import com.azure.core.http.HttpPipelinePosition;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.policy.HttpPipelinePolicy;

import reactor.core.publisher.Mono;

/**
 * Counts the body bytes of every HTTP request an Azure SDK client transmits, and of each response it receives, by
 * their {@code Content-Length}. Placed per retry, so that every attempt that went over the wire is counted.
 */
public final class AzTrafficPolicy implements HttpPipelinePolicy {
    private final TrafficCounter counter;

    public AzTrafficPolicy(TrafficCounter counter) {
        this.counter = counter;
    }

    @Override
    public HttpPipelinePosition getPipelinePosition() {
        return HttpPipelinePosition.PER_RETRY;
    }

    @Override
    public Mono<HttpResponse> process(HttpPipelineCallContext context, HttpPipelineNextPolicy next) {
        HttpRequest request = context.getHttpRequest();
        return next.process().doOnSuccess(response -> count(request, response));
    }

    @Override
    public HttpResponse processSync(HttpPipelineCallContext context, HttpPipelineNextSyncPolicy next) {
        HttpRequest request = context.getHttpRequest();
        HttpResponse response = next.processSync();
        count(request, response);
        return response;
    }

    private void count(HttpRequest request, HttpResponse response) {
        counter.addBytesSent(TrafficUtil.contentLength(request.getHeaders().getValue(HttpHeaderName.CONTENT_LENGTH)));
        if (response != null && request.getHttpMethod() != HttpMethod.HEAD) {
            counter.addBytesReceived(
                    TrafficUtil.contentLength(response.getHeaders().getValue(HttpHeaderName.CONTENT_LENGTH)));
        }
    }
}
