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

import java.io.IOException;

import org.apache.http.HttpEntity;
import org.apache.http.HttpEntityEnclosingRequest;
import org.apache.http.HttpHost;
import org.apache.http.HttpRequest;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.conn.ClientConnectionManager;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.params.HttpParams;
import org.apache.http.protocol.HttpContext;
import org.apache.hyracks.api.network.TrafficCounter;

/**
 * Counts the body bytes of every request an Apache HTTP client sends, and of each response it receives, by their
 * declared lengths. A body of unknown length (chunked) is not counted, nor is the body a HEAD response only
 * describes.
 */
public final class TrafficCountingHttpClient extends CloseableHttpClient {
    private final CloseableHttpClient delegate;
    private final TrafficCounter counter;

    public TrafficCountingHttpClient(CloseableHttpClient delegate, TrafficCounter counter) {
        this.delegate = delegate;
        this.counter = counter;
    }

    @Override
    protected CloseableHttpResponse doExecute(HttpHost target, HttpRequest request, HttpContext context)
            throws IOException {
        CloseableHttpResponse response = delegate.execute(target, request, context);
        if (request instanceof HttpEntityEnclosingRequest enclosing) {
            counter.addBytesSent(length(enclosing.getEntity()));
        }
        if (!"HEAD".equals(request.getRequestLine().getMethod())) {
            counter.addBytesReceived(length(response.getEntity()));
        }
        return response;
    }

    private static long length(HttpEntity entity) {
        return entity == null ? 0 : Math.max(0, entity.getContentLength());
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }

    @Override
    @Deprecated
    public HttpParams getParams() {
        return delegate.getParams();
    }

    @Override
    @Deprecated
    public ClientConnectionManager getConnectionManager() {
        return delegate.getConnectionManager();
    }
}
