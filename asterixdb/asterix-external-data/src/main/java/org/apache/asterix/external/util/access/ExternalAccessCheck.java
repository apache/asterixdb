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

import static org.apache.hyracks.api.util.ExceptionUtils.getMessageOrToString;

import java.util.Map;
import java.util.UUID;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.external.util.ExternalDataConstants;

/**
 * Checks that an external store can be reached and used with a set of connection properties alone, without the
 * dataset definition that {@code validateProperties} needs.
 * <p>
 * Without a container it can only establish that the endpoint answers and takes the credentials. With one it lists
 * a single object under the prefix, exactly as creating a dataset there would, and on request proves write access by
 * creating and removing one object.
 */
public final class ExternalAccessCheck {

    public static final String STAGE_CONNECT = "connect";
    public static final String STAGE_AUTHENTICATE = "authenticate";
    public static final String STAGE_READ = "read";
    public static final String STAGE_WRITE = "write";

    static final String TEST_OBJECT_PREFIX = ".access-check-";

    private ExternalAccessCheck() {
    }

    /**
     * @param configuration
     *            the store's connection properties, including {@link ExternalDataConstants#KEY_EXTERNAL_SOURCE_TYPE}
     * @param container
     *            the container to check access to, or null to check the endpoint and credentials only
     * @param prefix
     *            the prefix within {@code container} that access may be limited to, or null
     * @param write
     *            whether to also create and remove an object under {@code prefix}; requires a container
     * @param report
     *            receives each stage's outcome; a failed stage is reported here, not thrown
     * @throws CompilationException
     *             if the properties name no store this check supports, or {@code write} is asked without a container
     */
    public static void check(IApplicationContext appCtx, Map<String, String> configuration, String container,
            String prefix, boolean write, IExternalAccessReport report) throws CompilationException {
        boolean hasContainer = container != null && !container.isEmpty();
        if (write && !hasContainer) {
            throw new CompilationException(ErrorCode.PARAMETERS_REQUIRED,
                    ExternalDataConstants.CONTAINER_NAME_FIELD_NAME);
        }
        String type = configuration.get(ExternalDataConstants.KEY_EXTERNAL_SOURCE_TYPE);
        IExternalStoreAccess store;
        try {
            store = open(appCtx, configuration, type);
        } catch (CompilationException e) {
            report.failed(STAGE_CONNECT, e);
            return;
        } catch (Exception e) {
            report.failed(STAGE_CONNECT, sourceError(e));
            return;
        }
        if (store == null) {
            throw new CompilationException(ErrorCode.UNKNOWN_ADAPTER, String.valueOf(type));
        }
        try (store) {
            if (hasContainer) {
                checkRead(store, container, prefix, report);
                if (write) {
                    // not conditional on the read: credentials that may only write are legitimate for a destination
                    checkWrite(store, container, prefix, report);
                }
            } else {
                checkStoreOnly(store, report);
            }
        }
    }

    private static IExternalStoreAccess open(IApplicationContext appCtx, Map<String, String> configuration, String type)
            throws CompilationException {
        if (type == null) {
            return null;
        }
        switch (type.toUpperCase()) {
            case ExternalDataConstants.KEY_ADAPTER_NAME_AWS_S3:
                return S3StoreAccess.open(appCtx, configuration);
            case ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_BLOB:
                return AzureBlobStoreAccess.open(appCtx, configuration);
            case ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_DATALAKE:
                return AzureDatalakeStoreAccess.open(appCtx, configuration);
            case ExternalDataConstants.KEY_ADAPTER_NAME_GCS:
                return GCSStoreAccess.open(appCtx, configuration);
            default:
                return null;
        }
    }

    static void checkStoreOnly(IExternalStoreAccess store, IExternalAccessReport report) {
        String reached = store.isAnonymous() ? STAGE_CONNECT : STAGE_AUTHENTICATE;
        String reachedDetail = store.isAnonymous() ? "connected" : "connected, and the credentials were accepted";
        if (!store.canListContainers()) {
            report.undetermined(STAGE_READ, "nothing can be listed without a container; supply one to check access");
            return;
        }
        try {
            store.listContainers();
            report.passed(reached, reachedDetail);
        } catch (Exception e) {
            // without credentials every refusal is the store declining an unknown caller, so it shows only that the
            // endpoint is there; with them, a refusal that is not a rejection of the credentials shows they are known
            boolean decidesNothing = store.isAnonymous() ? store.isServiceResponse(e) : store.isPermissionDenied(e);
            if (decidesNothing) {
                report.passed(reached, reachedDetail);
                report.undetermined(STAGE_READ, "not permitted to list containers; supply a container, and a prefix"
                        + " if access is limited to one, to check access");
            } else {
                report.failed(store.isServiceResponse(e) ? STAGE_AUTHENTICATE : STAGE_CONNECT, sourceError(e));
            }
        }
    }

    static void checkRead(IExternalStoreAccess store, String container, String prefix, IExternalAccessReport report) {
        try {
            store.listOne(container, prefix == null ? "" : prefix);
            report.passed(STAGE_READ, "listed " + display(container, prefix));
        } catch (Exception e) {
            report.failed(STAGE_READ, sourceError(e));
        }
    }

    static void checkWrite(IExternalStoreAccess store, String container, String prefix, IExternalAccessReport report) {
        String key = testObjectKey(prefix);
        try {
            store.put(container, key, new byte[] { 0 });
        } catch (Exception e) {
            report.failed(STAGE_WRITE, sinkError(getMessageOrToString(e), e));
            return;
        }
        try {
            store.delete(container, key);
            report.passed(STAGE_WRITE, "created and removed an object under " + display(container, prefix));
        } catch (Exception e) {
            // name it: the write did succeed, and the object is now the caller's to remove
            report.failed(STAGE_WRITE, sinkError(
                    "created " + display(container, key) + " but could not remove it: " + getMessageOrToString(e), e));
        }
    }

    static String testObjectKey(String prefix) {
        String directory = prefix == null || prefix.isEmpty() || prefix.endsWith("/") ? prefix : prefix + "/";
        return (directory == null ? "" : directory) + TEST_OBJECT_PREFIX + UUID.randomUUID();
    }

    private static CompilationException sourceError(Exception e) {
        return new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR, e, getMessageOrToString(e));
    }

    private static CompilationException sinkError(String message, Exception e) {
        return new CompilationException(ErrorCode.EXTERNAL_SINK_ERROR, e, message);
    }

    private static String display(String container, String path) {
        return path == null || path.isEmpty() ? container : container + "/" + path;
    }
}
