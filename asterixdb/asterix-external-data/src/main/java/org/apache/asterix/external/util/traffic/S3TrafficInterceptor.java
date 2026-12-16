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

import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.http.SdkHttpMethod;

/**
 * Counts the body bytes of every HTTP request an AWS SDK client transmits, and of each response it receives, by
 * their {@code Content-Length}. A response with no declared length (chunked) is not counted, nor is the body a HEAD
 * response only describes.
 */
public final class S3TrafficInterceptor implements ExecutionInterceptor {
    private final TrafficCounter counter;

    public S3TrafficInterceptor(TrafficCounter counter) {
        this.counter = counter;
    }

    @Override
    public void afterTransmission(Context.AfterTransmission context, ExecutionAttributes executionAttributes) {
        counter.addBytesSent(TrafficUtil.contentLength(context.httpRequest().firstMatchingHeader("Content-Length")));
        if (context.httpRequest().method() != SdkHttpMethod.HEAD) {
            counter.addBytesReceived(
                    TrafficUtil.contentLength(context.httpResponse().firstMatchingHeader("Content-Length")));
        }
    }
}
