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
package org.apache.hyracks.storage.am.lsm.common.api;

import org.apache.hyracks.api.exceptions.HyracksDataException;

/**
 * Schedules IO operations for LSM indexes
 */
public interface ILSMIOOperationScheduler {

    /**
     * Schedule an IO operation
     * @param operation
     * @throws HyracksDataException
     */
    void scheduleOperation(ILSMIOOperation operation) throws HyracksDataException;

    /**
     * Notify an IO operation has completed
     * @param operation
     * @throws HyracksDataException
     */
    void completeOperation(ILSMIOOperation operation) throws HyracksDataException;

    /**
     * Declares that the caller is about to wait for a batch of flushes it has scheduled, such as those of every
     * partition of an index it is closing. Until the matching {@link #endFlushDrain()}, a scheduler which limits
     * the number of concurrently running flushes may apply a higher limit, so that the wait is not bounded by a
     * limit meant for flushes which run alongside ingestion. Drains nest: the higher limit applies while any is
     * open. Every call must be matched by one call of {@link #endFlushDrain()}.
     */
    default void beginFlushDrain() {
        // no limit to raise by default
    }

    /**
     * Ends a drain begun with {@link #beginFlushDrain()}. Flushes already running are not affected.
     */
    default void endFlushDrain() {
        // no limit to restore by default
    }
}
