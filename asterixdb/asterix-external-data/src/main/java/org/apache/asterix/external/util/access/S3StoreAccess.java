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

import static org.apache.asterix.external.util.aws.AwsConstants.ERROR_METHOD_NOT_IMPLEMENTED;

import java.util.Map;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.external.util.aws.AwsUtils;
import org.apache.asterix.external.util.aws.AwsUtils.CloseableAwsClients;
import org.apache.asterix.external.util.aws.s3.S3Utils;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.ListBucketsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

final class S3StoreAccess implements IExternalStoreAccess {

    // InvalidAccessKeyId and SignatureDoesNotMatch are 403s as well, so the status alone does not tell a
    // refused operation from refused credentials
    static final String ERROR_ACCESS_DENIED = "AccessDenied";

    private final S3Client s3;
    private final CloseableAwsClients clients;
    private final boolean anonymous;

    S3StoreAccess(S3Client s3, CloseableAwsClients clients, boolean anonymous) {
        this.s3 = s3;
        this.clients = clients;
        this.anonymous = anonymous;
    }

    static S3StoreAccess open(IApplicationContext appCtx, Map<String, String> configuration)
            throws CompilationException {
        boolean anonymous = AwsUtils.getAuthenticationType(configuration) == AwsUtils.AuthenticationType.ANONYMOUS;
        CloseableAwsClients clients = S3Utils.buildClient(appCtx, configuration);
        return new S3StoreAccess((S3Client) clients.getConsumingClient(), clients, anonymous);
    }

    @Override
    public boolean isAnonymous() {
        return anonymous;
    }

    @Override
    public void listContainers() {
        s3.listBuckets(ListBucketsRequest.builder().maxBuckets(1).build());
    }

    @Override
    public void listOne(String container, String prefix) {
        try {
            s3.listObjectsV2(ListObjectsV2Request.builder().bucket(container).prefix(prefix).maxKeys(1).build());
        } catch (S3Exception e) {
            // some S3-compatible stores only have the original listing API
            if (!ERROR_METHOD_NOT_IMPLEMENTED.equals(errorCode(e))) {
                throw e;
            }
            s3.listObjects(ListObjectsRequest.builder().bucket(container).prefix(prefix).maxKeys(1).build());
        }
    }

    @Override
    public void put(String container, String key, byte[] content) {
        s3.putObject(PutObjectRequest.builder().bucket(container).key(key).build(), RequestBody.fromBytes(content));
    }

    @Override
    public void delete(String container, String key) {
        s3.deleteObject(DeleteObjectRequest.builder().bucket(container).key(key).build());
    }

    @Override
    public boolean isServiceResponse(Throwable failure) {
        return failure instanceof AwsServiceException;
    }

    @Override
    public boolean isPermissionDenied(Throwable failure) {
        return failure instanceof AwsServiceException && ERROR_ACCESS_DENIED.equals(errorCode(failure));
    }

    private static String errorCode(Throwable failure) {
        AwsServiceException e = (AwsServiceException) failure;
        return e.awsErrorDetails() == null ? null : e.awsErrorDetails().errorCode();
    }

    @Override
    public void close() {
        if (clients != null) {
            AwsUtils.closeClients(clients);
        }
    }
}
