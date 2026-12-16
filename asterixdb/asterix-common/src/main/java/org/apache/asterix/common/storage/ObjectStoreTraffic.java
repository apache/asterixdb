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
package org.apache.asterix.common.storage;

import org.apache.hyracks.api.network.TrafficCounter;

/**
 * Process-wide HTTP body bytes exchanged with object stores (S3, Azure Blob Storage and Data Lake, GCS), split by
 * what the store is used for. Counted from the declared lengths of request and response bodies, so protocol
 * headers and TLS framing are not included.
 */
public final class ObjectStoreTraffic {
    /**
     * Traffic with the object store that holds this cluster's own data (cloud deployments).
     */
    public static final TrafficCounter REMOTE_STORAGE = new TrafficCounter();

    /**
     * Traffic with object stores read by external collections, or written by COPY TO.
     */
    public static final TrafficCounter EXTERNAL_STORAGE = new TrafficCounter();

    private ObjectStoreTraffic() {
    }
}
