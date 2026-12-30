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
package org.apache.asterix.external.util.aws.s3;

import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.junit.Assert;
import org.junit.Test;

import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.S3Exception;

public class S3ListingFailureTest {

    private static final SdkException NO_SUCH_BUCKET =
            NoSuchBucketException.builder().message("The specified bucket does not exist").build();
    private static final SdkException NOT_IMPLEMENTED = S3Exception.builder().message("not implemented").build();

    @Test
    public void missingBucketIsNamed() {
        assertMissing(S3Utils.listingFailure("my-bucket", NO_SUCH_BUCKET, NO_SUCH_BUCKET));
    }

    @Test
    public void missingBucketFoundByTheOriginalListingIsNamed() {
        assertMissing(S3Utils.listingFailure("my-bucket", NO_SUCH_BUCKET, NOT_IMPLEMENTED));
    }

    @Test
    public void otherFailuresAreSourceErrors() {
        SdkException cause = SdkClientException.create("connection refused");
        CompilationException e = S3Utils.listingFailure("my-bucket", cause, cause);
        Assert.assertTrue(e.toString(), e.matches(ErrorCode.EXTERNAL_SOURCE_ERROR));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("connection refused"));
        Assert.assertSame(cause, e.getCause());
    }

    private static void assertMissing(CompilationException e) {
        Assert.assertTrue(e.toString(), e.matches(ErrorCode.EXTERNAL_SOURCE_CONTAINER_NOT_FOUND));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("External source container my-bucket not found"));
        Assert.assertSame(NO_SUCH_BUCKET, e.getCause());
    }
}
