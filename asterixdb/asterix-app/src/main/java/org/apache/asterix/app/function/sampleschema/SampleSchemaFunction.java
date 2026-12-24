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
package org.apache.asterix.app.function.sampleschema;

import static org.apache.asterix.app.message.ExecuteStatementRequestMessage.DEFAULT_NC_TIMEOUT_MILLIS;

import java.util.concurrent.TimeUnit;

import org.apache.asterix.app.message.CalculateSampleSchemaRequestMessage;
import org.apache.asterix.app.message.CalculateSchemaResponseMessage;
import org.apache.asterix.common.messaging.api.INCMessageBroker;
import org.apache.asterix.common.messaging.api.MessageFuture;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.external.api.IRecordReader;
import org.apache.asterix.metadata.declared.AbstractDatasourceFunction;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.runtime.schemainference.RowMetadata;
import org.apache.asterix.runtime.schemainference.RowSchemaTransformer;
import org.apache.hyracks.algebricks.common.constraints.AlgebricksAbsolutePartitionConstraint;
import org.apache.hyracks.api.application.INCServiceContext;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.dataflow.std.file.IFileSplitProvider;

public class SampleSchemaFunction extends AbstractDatasourceFunction {

    private static final long serialVersionUID = 3L;
    private final String database;
    private final DataverseName dataverse;
    private final String collection;
    private final IFileSplitProvider splitProvider;
    private final IBinaryComparatorFactory[] comparatorFactories;
    private final int numPrimaryKeys;
    private final ARecordType itemType;

    SampleSchemaFunction(AlgebricksAbsolutePartitionConstraint locations, String database, DataverseName dataverse,
            String collection, IFileSplitProvider splitProvider, IBinaryComparatorFactory[] comparatorFactories,
            int numPrimaryKeys, ARecordType itemType) {
        super(locations);
        this.database = database;
        this.dataverse = dataverse;
        this.collection = collection;
        this.splitProvider = splitProvider;
        this.comparatorFactories = comparatorFactories;
        this.numPrimaryKeys = numPrimaryKeys;
        this.itemType = itemType;
    }

    @Override
    public IRecordReader<char[]> createRecordReader(IHyracksTaskContext ctx, int partition)
            throws HyracksDataException {
        INCServiceContext serviceCtx = ctx.getJobletContext().getServiceContext();
        INCMessageBroker messageBroker = (INCMessageBroker) serviceCtx.getMessageBroker();
        MessageFuture messageFuture = messageBroker.registerMessageFuture();
        long futureId = messageFuture.getFutureId();
        CalculateSampleSchemaRequestMessage request =
                new CalculateSampleSchemaRequestMessage(serviceCtx.getNodeId(), futureId, database, dataverse,
                        collection, splitProvider, comparatorFactories, numPrimaryKeys, itemType);
        try {
            messageBroker.sendMessageToPrimaryCC(request);
            CalculateSchemaResponseMessage response = (CalculateSchemaResponseMessage) messageFuture
                    .get(DEFAULT_NC_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            if (response.getFailure() != null) {
                throw HyracksDataException.create(response.getFailure());
            }
            RowMetadata rowMetadata = new RowMetadata();
            new RowSchemaTransformer(rowMetadata, rowMetadata.getRoot())
                    .transform(response.getSerSchema().getStorage());
            return new SampleSchemaReader(rowMetadata);
        } catch (Exception e) {
            throw HyracksDataException.create(e);
        } finally {
            messageBroker.deregisterMessageFuture(futureId);
        }
    }
}
