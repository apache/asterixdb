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

/**
 * The few operations an {@link ExternalAccessCheck} needs of an external store. Each throws whatever the store's
 * client throws; the check classifies it through {@link #isServiceResponse} and {@link #isPermissionDenied}.
 */
public interface IExternalStoreAccess extends AutoCloseable {

    /** @return whether the store is addressed without credentials */
    boolean isAnonymous();

    /** @return false if the store has no listing above a container that these properties can address */
    default boolean canListContainers() {
        return true;
    }

    /** Lists at most one container. */
    void listContainers() throws Exception;

    /** Lists at most one object of {@code container} under {@code prefix}, as creating a dataset there does. */
    void listOne(String container, String prefix) throws Exception;

    void put(String container, String key, byte[] content) throws Exception;

    void delete(String container, String key) throws Exception;

    /** @return whether the failure is an answer from the store, as opposed to a failure to reach it */
    boolean isServiceResponse(Throwable failure);

    /**
     * @return whether the store knew the caller and refused the operation, which is what credentials limited to one
     *         container get from a listing of containers. Rejected credentials must not qualify.
     */
    boolean isPermissionDenied(Throwable failure);

    @Override
    void close();
}
