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

import static org.apache.asterix.external.util.google.GCSConstants.APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME;
import static org.apache.asterix.external.util.google.GCSConstants.IMPERSONATE_SERVICE_ACCOUNT_FIELD_NAME;
import static org.apache.asterix.external.util.google.GCSConstants.JSON_CREDENTIALS_FIELD_NAME;

import java.util.Map;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.external.util.ExternalDataUtils;
import org.apache.asterix.external.util.google.GCSUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;

final class GCSStoreAccess implements IExternalStoreAccess {

    private static final Logger LOGGER = LogManager.getLogger();

    private final Storage storage;
    private final boolean anonymous;

    private GCSStoreAccess(Storage storage, boolean anonymous) {
        this.storage = storage;
        this.anonymous = anonymous;
    }

    static GCSStoreAccess open(IApplicationContext appCtx, Map<String, String> configuration)
            throws CompilationException {
        return new GCSStoreAccess(GCSUtils.buildClient(appCtx, configuration), isAnonymous(configuration));
    }

    // decided as the client builder decides it, for which an authentication flag set to false provides nothing
    static boolean isAnonymous(Map<String, String> configuration) throws CompilationException {
        return ExternalDataUtils.getFirstProvided(configuration, APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME,
                JSON_CREDENTIALS_FIELD_NAME, IMPERSONATE_SERVICE_ACCOUNT_FIELD_NAME).isEmpty();
    }

    @Override
    public boolean isAnonymous() {
        return anonymous;
    }

    @Override
    public boolean canListContainers() {
        // buckets are listed by project, and not every kind of credentials names one
        return storage.getOptions().getProjectId() != null;
    }

    @Override
    public void listContainers() {
        storage.list(Storage.BucketListOption.pageSize(1)).getValues().iterator().hasNext();
    }

    @Override
    public void listOne(String container, String prefix) {
        storage.list(container, Storage.BlobListOption.pageSize(1), Storage.BlobListOption.prefix(prefix)).getValues()
                .iterator().hasNext();
    }

    @Override
    public void put(String container, String key, byte[] content) {
        storage.create(BlobInfo.newBuilder(BlobId.of(container, key)).build(), content);
    }

    @Override
    public void delete(String container, String key) {
        storage.delete(BlobId.of(container, key));
    }

    @Override
    public boolean isServiceResponse(Throwable failure) {
        // a failure that never got an HTTP status, such as a refused connection, carries no code
        return failure instanceof StorageException && ((StorageException) failure).getCode() >= 400;
    }

    @Override
    public boolean isPermissionDenied(Throwable failure) {
        // rejected credentials are a 401
        return failure instanceof StorageException && ((StorageException) failure).getCode() == 403;
    }

    @Override
    public void close() {
        try {
            storage.close();
        } catch (Exception e) {
            LOGGER.debug("failed to close the storage client", e);
        }
    }
}
