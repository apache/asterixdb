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

import java.util.Map;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.external.util.azure.blob.BlobUtils;

import com.azure.core.util.BinaryData;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.models.ListBlobContainersOptions;
import com.azure.storage.blob.models.ListBlobsOptions;

final class AzureBlobStoreAccess implements IExternalStoreAccess {

    private final BlobServiceClient client;
    private final boolean anonymous;
    private final boolean canListContainers;

    private AzureBlobStoreAccess(BlobServiceClient client, boolean anonymous, boolean canListContainers) {
        this.client = client;
        this.anonymous = anonymous;
        this.canListContainers = canListContainers;
    }

    static AzureBlobStoreAccess open(IApplicationContext appCtx, Map<String, String> configuration)
            throws CompilationException {
        return new AzureBlobStoreAccess(BlobUtils.buildClient(appCtx, configuration),
                AzureAccess.isAnonymous(configuration), !AzureAccess.isResourceScopedSignature(configuration));
    }

    @Override
    public boolean isAnonymous() {
        return anonymous;
    }

    @Override
    public boolean canListContainers() {
        return canListContainers;
    }

    @Override
    public void listContainers() {
        client.listBlobContainers(new ListBlobContainersOptions().setMaxResultsPerPage(1), null).iterator().hasNext();
    }

    @Override
    public void listOne(String container, String prefix) {
        ListBlobsOptions options = new ListBlobsOptions().setPrefix(prefix).setMaxResultsPerPage(1);
        client.getBlobContainerClient(container).listBlobs(options, null).iterator().hasNext();
    }

    @Override
    public void put(String container, String key, byte[] content) {
        client.getBlobContainerClient(container).getBlobClient(key).upload(BinaryData.fromBytes(content), true);
    }

    @Override
    public void delete(String container, String key) {
        client.getBlobContainerClient(container).getBlobClient(key).delete();
    }

    @Override
    public boolean isServiceResponse(Throwable failure) {
        return AzureAccess.isServiceResponse(failure);
    }

    @Override
    public boolean isPermissionDenied(Throwable failure) {
        if (!(failure instanceof BlobStorageException)) {
            return false;
        }
        BlobStorageException e = (BlobStorageException) failure;
        return AzureAccess.isPermissionDenied(e.getStatusCode(),
                e.getErrorCode() == null ? null : e.getErrorCode().toString());
    }

    @Override
    public void close() {
        // the client holds nothing that outlives its requests
    }
}
