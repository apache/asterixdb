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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.net.URI;

import org.apache.http.HttpHost;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpHead;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.protocol.HttpContext;
import org.apache.hyracks.api.network.TrafficCounter;
import org.junit.Assert;
import org.junit.Test;

import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpPipeline;
import com.azure.core.http.HttpPipelineBuilder;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;

import reactor.core.publisher.Mono;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.http.SdkHttpResponse;

public class TrafficHooksTest {

    @Test
    public void contentLengthToleratesMissingAndMalformedHeaders() {
        Assert.assertEquals(0, TrafficUtil.contentLength((String) null));
        Assert.assertEquals(0, TrafficUtil.contentLength("chunked"));
        Assert.assertEquals(0, TrafficUtil.contentLength("-5"));
        Assert.assertEquals(42, TrafficUtil.contentLength(" 42 "));
    }

    @Test
    public void s3InterceptorCountsBodiesButNotHeadResponses() {
        TrafficCounter counter = new TrafficCounter();
        S3TrafficInterceptor interceptor = new S3TrafficInterceptor(counter);

        interceptor.afterTransmission(s3(SdkHttpMethod.PUT, "100", "0"), new ExecutionAttributes());
        interceptor.afterTransmission(s3(SdkHttpMethod.GET, null, "250"), new ExecutionAttributes());
        interceptor.afterTransmission(s3(SdkHttpMethod.HEAD, null, "999999"), new ExecutionAttributes());

        Assert.assertEquals(100, counter.getBytesSent());
        Assert.assertEquals(250, counter.getBytesReceived());
    }

    @Test
    public void azurePolicyCountsBodiesButNotHeadResponses() {
        TrafficCounter counter = new TrafficCounter();
        AzTrafficPolicy policy = new AzTrafficPolicy(counter);

        send(policy, HttpMethod.PUT, 300, 0);
        send(policy, HttpMethod.GET, -1, 700);
        send(policy, HttpMethod.HEAD, -1, 999999);

        Assert.assertEquals(300, counter.getBytesSent());
        Assert.assertEquals(700, counter.getBytesReceived());
    }

    @Test
    public void apacheClientCountsBodiesButNotHeadResponses() throws Exception {
        TrafficCounter counter = new TrafficCounter();
        CloseableHttpClient delegate = mock(CloseableHttpClient.class);
        CloseableHttpResponse withBody = mock(CloseableHttpResponse.class);
        when(withBody.getEntity()).thenReturn(new ByteArrayEntity(new byte[64]));
        when(delegate.execute(org.mockito.ArgumentMatchers.any(HttpHost.class),
                org.mockito.ArgumentMatchers.any(org.apache.http.HttpRequest.class),
                org.mockito.ArgumentMatchers.<HttpContext> any())).thenReturn(withBody);

        try (TrafficCountingHttpClient client = new TrafficCountingHttpClient(delegate, counter)) {
            HttpPut put = new HttpPut("https://storage.example/upload");
            put.setEntity(new ByteArrayEntity(new byte[16]));
            client.execute(HttpHost.create("https://storage.example"), put);
            client.execute(HttpHost.create("https://storage.example"), new HttpGet("https://storage.example/o"));
            client.execute(HttpHost.create("https://storage.example"), new HttpHead("https://storage.example/o"));
        }

        Assert.assertEquals(16, counter.getBytesSent());
        // the PUT and the GET responses, not the HEAD
        Assert.assertEquals(128, counter.getBytesReceived());
    }

    private static Context.AfterTransmission s3(SdkHttpMethod method, String requestLength, String responseLength) {
        SdkHttpRequest.Builder request =
                SdkHttpRequest.builder().method(method).uri(URI.create("https://bucket.s3.example/key"));
        if (requestLength != null) {
            request.putHeader("Content-Length", requestLength);
        }
        SdkHttpResponse.Builder response = SdkHttpResponse.builder().statusCode(200);
        if (responseLength != null) {
            response.putHeader("Content-Length", responseLength);
        }
        Context.AfterTransmission context = mock(Context.AfterTransmission.class);
        when(context.httpRequest()).thenReturn(request.build());
        when(context.httpResponse()).thenReturn(response.build());
        return context;
    }

    private static void send(AzTrafficPolicy policy, HttpMethod method, long requestLength, long responseLength) {
        HttpRequest request = new HttpRequest(method, "https://account.blob.example/container/blob");
        if (requestLength >= 0) {
            request.setHeader(HttpHeaderName.CONTENT_LENGTH, Long.toString(requestLength));
        }
        HttpResponse response = mock(HttpResponse.class);
        when(response.getHeaders())
                .thenReturn(new HttpHeaders().set(HttpHeaderName.CONTENT_LENGTH, Long.toString(responseLength)));
        HttpPipeline pipeline = new HttpPipelineBuilder().policies(policy).httpClient(r -> Mono.just(response)).build();
        pipeline.sendSync(request, com.azure.core.util.Context.NONE);
    }
}
