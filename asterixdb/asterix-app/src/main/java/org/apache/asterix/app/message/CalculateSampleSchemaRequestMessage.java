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
package org.apache.asterix.app.message;

import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.common.messaging.api.ICcAddressedMessage;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.messaging.CCMessageBroker;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.utils.SchemaUtil;
import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.dataflow.std.file.IFileSplitProvider;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Sent by the node running sample-schema: the CC gathers the schema of every node's sample and answers with the
 * merged tree in a {@link CalculateSchemaResponseMessage}.
 */
public class CalculateSampleSchemaRequestMessage implements ICcAddressedMessage {

    private static final Logger LOGGER = LogManager.getLogger();
    private static final long serialVersionUID = 1L;
    private final String nodeId;
    private final long reqId;
    private final String database;
    private final DataverseName dataverse;
    private final String collection;
    private final IFileSplitProvider splitProvider;
    private final IBinaryComparatorFactory[] comparatorFactories;
    private final int numPrimaryKeys;
    private final ARecordType itemType;

    public CalculateSampleSchemaRequestMessage(String nodeId, long reqId, String database, DataverseName dataverse,
            String collection, IFileSplitProvider splitProvider, IBinaryComparatorFactory[] comparatorFactories,
            int numPrimaryKeys, ARecordType itemType) {
        this.nodeId = nodeId;
        this.reqId = reqId;
        this.database = database;
        this.dataverse = dataverse;
        this.collection = collection;
        this.splitProvider = splitProvider;
        this.comparatorFactories = comparatorFactories;
        this.numPrimaryKeys = numPrimaryKeys;
        this.itemType = itemType;
    }

    @Override
    public void handle(ICcApplicationContext appCtx) throws HyracksDataException {
        CCMessageBroker messageBroker = (CCMessageBroker) appCtx.getServiceContext().getMessageBroker();
        CalculateSchemaResponseMessage response;
        try {
            response = new CalculateSchemaResponseMessage(reqId, SchemaUtil.getSampleSchema(appCtx, database, dataverse,
                    collection, splitProvider, comparatorFactories, numPrimaryKeys, itemType), null);
        } catch (Exception e) {
            response = new CalculateSchemaResponseMessage(reqId, null, e);
        }
        try {
            messageBroker.sendApplicationMessageToNC(response, nodeId);
        } catch (Exception e) {
            LOGGER.info("Failed to send the sample schema to {}", nodeId, e);
            throw HyracksDataException.create(e);
        }
    }
}
