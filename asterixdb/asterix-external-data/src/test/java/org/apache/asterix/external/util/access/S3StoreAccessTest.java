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
package org.apache.asterix.external.util.access;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Exception;

public class S3StoreAccessTest {

    private final S3Client s3 = mock(S3Client.class);
    private final S3StoreAccess access = new S3StoreAccess(s3, null, false);

    private static S3Exception s3Error(int status, String code) {
        return (S3Exception) S3Exception.builder().statusCode(status).message(code)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode(code).errorMessage(code).build()).build();
    }

    @Test
    public void listsOneObjectUnderThePrefix() {
        when(s3.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(ListObjectsV2Response.builder().build());
        access.listOne("bucket", "a/b/");
        ArgumentCaptor<ListObjectsV2Request> request = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(s3).listObjectsV2(request.capture());
        Assert.assertEquals("bucket", request.getValue().bucket());
        Assert.assertEquals("a/b/", request.getValue().prefix());
        Assert.assertEquals(Integer.valueOf(1), request.getValue().maxKeys());
        verify(s3, never()).listObjects(any(ListObjectsRequest.class));
    }

    @Test
    public void fallsBackToTheOriginalListingWhereV2IsNotImplemented() {
        when(s3.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(s3Error(501, "NotImplemented"));
        when(s3.listObjects(any(ListObjectsRequest.class))).thenReturn(ListObjectsResponse.builder().build());
        access.listOne("bucket", "a/");
        ArgumentCaptor<ListObjectsRequest> request = ArgumentCaptor.forClass(ListObjectsRequest.class);
        verify(s3).listObjects(request.capture());
        Assert.assertEquals("a/", request.getValue().prefix());
        Assert.assertEquals(Integer.valueOf(1), request.getValue().maxKeys());
    }

    @Test
    public void otherListingFailuresAreNotRetried() {
        when(s3.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(s3Error(404, "NoSuchBucket"));
        try {
            access.listOne("bucket", "");
            Assert.fail("expected the listing failure");
        } catch (S3Exception e) {
            Assert.assertEquals("NoSuchBucket", e.awsErrorDetails().errorCode());
        }
        verify(s3, never()).listObjects(any(ListObjectsRequest.class));
    }

    @Test
    public void onlyAccessDeniedCountsAsPermissionDenied() {
        Assert.assertTrue(access.isPermissionDenied(s3Error(403, "AccessDenied")));
        // 403s as well, but they say the credentials themselves are wrong
        Assert.assertFalse(access.isPermissionDenied(s3Error(403, "InvalidAccessKeyId")));
        Assert.assertFalse(access.isPermissionDenied(s3Error(403, "SignatureDoesNotMatch")));
        Assert.assertFalse(access.isPermissionDenied(S3Exception.builder().statusCode(403).build()));
        Assert.assertFalse(access.isPermissionDenied(SdkClientException.create("unreachable")));
    }

    @Test
    public void clientSideFailuresAreNotServiceResponses() {
        Assert.assertTrue(access.isServiceResponse(s3Error(403, "AccessDenied")));
        Assert.assertFalse(access.isServiceResponse(SdkClientException.create("unreachable")));
    }
}
