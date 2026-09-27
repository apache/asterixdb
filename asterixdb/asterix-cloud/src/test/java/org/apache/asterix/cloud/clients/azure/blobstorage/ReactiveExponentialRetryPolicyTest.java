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
package org.apache.asterix.cloud.clients.azure.blobstorage;

import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hyracks.util.ExponentialRetryPolicy;
import org.junit.Assert;
import org.junit.Test;

import reactor.core.publisher.Mono;
import software.amazon.awssdk.core.exception.SdkServiceException;

/**
 * The reactive retry follows the blocking one: a client error is reported on the first attempt, and any other cloud
 * failure is retried.
 */
public class ReactiveExponentialRetryPolicyTest {

    @Test
    public void clientErrorIsNotRetried() {
        for (int status : new int[] { 403, 404 }) {
            AtomicInteger attempts = new AtomicInteger();
            Assert.assertThrows(SdkServiceException.class, () -> failFirst(attempts, status, Integer.MAX_VALUE));
            Assert.assertEquals(status + " must not be retried", 1, attempts.get());
        }
    }

    @Test
    public void otherFailuresAreRetried() {
        for (int status : new int[] { 408, 429, 503 }) {
            AtomicInteger attempts = new AtomicInteger();
            Assert.assertEquals("done", failFirst(attempts, status, 1));
            Assert.assertEquals(status + " must be retried once", 2, attempts.get());
        }
    }

    private static String failFirst(AtomicInteger attempts, int status, int failures) {
        return Mono
                .defer(() -> attempts.incrementAndGet() <= failures
                        ? Mono.<String> error(
                                SdkServiceException.builder().statusCode(status).message("status " + status).build())
                        : Mono.just("done"))
                .retryWhen(ReactiveExponentialRetryPolicy.retryPolicy(new ExponentialRetryPolicy(3, 1, 1))).block();
    }
}
