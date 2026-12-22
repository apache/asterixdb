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
package org.apache.hyracks.cloud.util;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.cloud.io.request.ICloudRequest;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import com.azure.core.exception.AzureException;
import com.azure.core.exception.HttpResponseException;
import com.azure.core.http.HttpResponse;
import com.google.cloud.BaseServiceException;
import com.google.cloud.BaseServiceException.ExceptionData;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkServiceException;

/**
 * Asserts that a failure raised by a cloud SDK enters the retry loop instead of propagating on the first attempt.
 * Azure was previously absent from {@link CloudRetryableRequestUtil}'s catch clause, so an Azure failure aborted the
 * operation immediately while the equivalent AWS failure was retried. A client error is the exception: it is reported
 * on the first attempt, whichever SDK raised it.
 */
public class CloudRetryableRequestUtilTest {

    @Test
    public void azureFailureIsRetried() throws HyracksDataException {
        assertRetriedOnce(() -> new AzureException("simulated Azure failure"));
    }

    @Test
    public void awsFailureIsRetried() throws HyracksDataException {
        assertRetriedOnce(() -> SdkServiceException.builder().statusCode(503).message("simulated AWS failure").build());
    }

    @Test
    public void retriableClientErrorsAreRetried() throws HyracksDataException {
        for (int status : new int[] { 408, 429 }) {
            assertRetriedOnce(() -> awsStatus(status));
            assertRetriedOnce(() -> gcsStatus(status));
            assertRetriedOnce(() -> azureStatus(status));
        }
    }

    /** A refused credential or a missing object does not change by waiting, so it is reported on the first attempt. */
    @Test
    public void clientErrorFailsFast() {
        for (int status : new int[] { 400, 403, 404, 409, 412 }) {
            assertNotRetried(() -> awsStatus(status));
            assertNotRetried(() -> gcsStatus(status));
            assertNotRetried(() -> azureStatus(status));
            assertNotRetried(() -> SdkClientException.create("wrapped", awsStatus(status)));
        }
    }

    /**
     * AWS sends some transient errors with a client status, such as a stalled S3 upload (400 RequestTimeout) or a
     * throttled credential refresh (400 Throttling from STS, wrapped in the failed request's SdkClientException).
     */
    @Test
    public void transientAwsErrorsAreRetried() throws HyracksDataException {
        assertRetriedOnce(() -> awsCode(400, "RequestTimeout"));
        assertRetriedOnce(() -> awsCode(400, "Throttling"));
        assertRetriedOnce(() -> SdkClientException.create("Unable to load credentials", awsCode(400, "Throttling")));
        assertRetriedOnce(() -> awsCode(400, "ExpiredToken"));
        assertRetriedOnce(() -> awsCode(400, "PriorRequestNotComplete"));
        assertRetriedOnce(() -> awsCode(403, "RequestTimeTooSkewed"));
        assertNotRetried(() -> awsCode(403, "AccessDenied"));
        assertNotRetried(() -> SdkClientException.create("wrapped", awsCode(404, "NoSuchKey")));
    }

    @Test
    public void clientErrors() {
        Assert.assertTrue(CloudRetryableRequestUtil.isClientError(awsStatus(404)));
        Assert.assertTrue(CloudRetryableRequestUtil.isClientError(new RuntimeException("a", awsStatus(403))));
        Assert.assertTrue(CloudRetryableRequestUtil.isClientError(gcsStatus(403)));
        Assert.assertTrue(CloudRetryableRequestUtil.isClientError(azureStatus(404)));
        Assert.assertFalse(CloudRetryableRequestUtil.isClientError(awsStatus(408)));
        Assert.assertFalse(CloudRetryableRequestUtil.isClientError(awsStatus(429)));
        Assert.assertFalse(CloudRetryableRequestUtil.isClientError(awsStatus(503)));
        Assert.assertTrue(CloudRetryableRequestUtil.isClientError(new RuntimeException("a", gcsStatus(404))));
        Assert.assertTrue(CloudRetryableRequestUtil.isClientError(awsCode(403, "AccessDenied")));
        Assert.assertFalse(CloudRetryableRequestUtil.isClientError(gcsStatus(429)));
        Assert.assertFalse(CloudRetryableRequestUtil.isClientError(gcsStatus(500)));
        Assert.assertFalse(CloudRetryableRequestUtil.isClientError(gcsStatus(0)));
        Assert.assertFalse(CloudRetryableRequestUtil.isClientError(SdkClientException.create("Unable to execute")));
        for (String code : new String[] { "RequestTimeout", "Throttling", "SlowDown", "ExpiredToken",
                "PriorRequestNotComplete", "RequestTimeTooSkewed" }) {
            Assert.assertFalse(code, CloudRetryableRequestUtil.isClientError(awsCode(400, code)));
        }
        Assert.assertFalse(CloudRetryableRequestUtil.isClientError(new HttpResponseException("no response", null)));
        Assert.assertFalse(CloudRetryableRequestUtil.isClientError(new IOException("reset")));
        RuntimeException first = new RuntimeException("first");
        RuntimeException second = new RuntimeException("second");
        first.initCause(second);
        second.initCause(first);
        Assert.assertFalse(CloudRetryableRequestUtil.isClientError(first));
    }

    private static SdkServiceException awsStatus(int status) {
        return SdkServiceException.builder().statusCode(status).message("status " + status).build();
    }

    private static BaseServiceException gcsStatus(int status) {
        return new BaseServiceException(ExceptionData.from(status, "status " + status, null, false)) {
            private static final long serialVersionUID = 1L;
        };
    }

    private static AwsServiceException awsCode(int status, String errorCode) {
        return AwsServiceException.builder().statusCode(status).message(errorCode)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode(errorCode).build()).build();
    }

    private static HttpResponseException azureStatus(int status) {
        HttpResponse response = Mockito.mock(HttpResponse.class);
        Mockito.when(response.getStatusCode()).thenReturn(status);
        return new HttpResponseException("status " + status, response);
    }

    private static void assertNotRetried(Supplier<RuntimeException> failure) {
        AtomicInteger attempts = new AtomicInteger();
        ICloudRequest request = () -> {
            attempts.incrementAndGet();
            throw failure.get();
        };
        Assert.assertThrows(HyracksDataException.class,
                () -> CloudRetryableRequestUtil.runWithNoRetryOnInterruption(request));
        Assert.assertThrows(HyracksDataException.class, () -> CloudRetryableRequestUtil.run(request));
        Assert.assertEquals(2, attempts.get());
    }

    /**
     * Fails the first attempt only, so the assertion costs a single minimum-length backoff rather than the full
     * retry budget. A failure type the retry loop does not catch propagates out of the call and fails the test.
     */
    private static void assertRetriedOnce(Supplier<RuntimeException> failure) throws HyracksDataException {
        AtomicInteger attempts = new AtomicInteger();
        ICloudRequest request = () -> {
            if (attempts.incrementAndGet() == 1) {
                throw failure.get();
            }
        };
        CloudRetryableRequestUtil.runWithNoRetryOnInterruption(request);
        Assert.assertEquals(2, attempts.get());
    }

    /**
     * {@link CloudRetryableRequestUtil#isRetryableFailure} accepts an I/O or cloud SDK failure at any depth of the
     * cause chain, and nothing else.
     */
    @Test
    public void retryableFailures() {
        Assert.assertTrue(CloudRetryableRequestUtil
                .isRetryableFailure(new RuntimeException("a", new RuntimeException("b", new IOException("reset")))));
        Assert.assertTrue(CloudRetryableRequestUtil
                .isRetryableFailure(new RuntimeException("a", SdkClientException.create("Unable to execute"))));
        Assert.assertTrue(CloudRetryableRequestUtil.isRetryableFailure(new AzureException("azure")));
    }

    @Test
    public void nonRetryableFailures() {
        Assert.assertFalse(CloudRetryableRequestUtil.isRetryableFailure(new NullPointerException("bug")));
        Assert.assertFalse(CloudRetryableRequestUtil.isRetryableFailure(new OutOfMemoryError("test")));
        Assert.assertFalse(CloudRetryableRequestUtil
                .isRetryableFailure(new ExceptionInInitializerError(new RuntimeException(new IOException("io")))));
    }
}
