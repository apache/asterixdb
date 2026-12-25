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
import java.util.Collections;

import org.apache.hyracks.http.api.IServletRequest;
import org.apache.hyracks.http.server.utils.HttpUtil;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;

public class QueryServiceRequestParametersTest {

    @Test
    public void jsonNullMeansParameterNotProvided() throws Exception {
        QueryServiceRequestParameters defaults = new QueryServiceRequestParameters();
        QueryServiceRequestParameters params =
                parse("{\"statement\":\"SELECT 1;\",\"client_context_id\":null,\"timeout\":null,\"pretty\":null}");
        Assert.assertNull(params.getClientContextID());
        Assert.assertEquals(defaults.getTimeout(), params.getTimeout());
        Assert.assertEquals(defaults.isPretty(), params.isPretty());
    }

    @Test
    public void jsonValuesAreStillRead() throws Exception {
        QueryServiceRequestParameters params = parse(
                "{\"statement\":\"SELECT 1;\",\"client_context_id\":\"abc\",\"timeout\":\"10s\",\"pretty\":true}");
        Assert.assertEquals("abc", params.getClientContextID());
        Assert.assertEquals(10000L, params.getTimeout());
        Assert.assertTrue(params.isPretty());
    }

    private static QueryServiceRequestParameters parse(String body) throws Exception {
        FullHttpRequest httpRequest = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
                "/query/service", Unpooled.copiedBuffer(body, StandardCharsets.UTF_8));
        httpRequest.headers().set(HttpHeaderNames.CONTENT_TYPE, HttpUtil.ContentType.APPLICATION_JSON);
        IServletRequest request = Mockito.mock(IServletRequest.class);
        Mockito.when(request.getHttpRequest()).thenReturn(httpRequest);
        QueryServiceRequestParameters params = new QueryServiceRequestParameters();
        params.setParameters(Mockito.mock(QueryServiceServlet.class), request, Collections.emptyMap());
        return params;
    }
}
