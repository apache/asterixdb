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
package org.apache.asterix.cloud.writer;

import org.apache.asterix.cloud.clients.ICloudClient;
import org.apache.hyracks.api.exceptions.HyracksDataException;

/**
 * Lends a writer its cloud client from the writer's open to its close or abort. The client holds connections and
 * shared credentials, so it is closed once no writer has it.
 */
interface ICloudClientLender {

    /**
     * @return the client, built if no writer has it
     */
    ICloudClient borrow() throws HyracksDataException;

    /**
     * Gives back the client {@link #borrow} returned. Called once per borrow.
     */
    void giveBack();
}
