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

import org.apache.asterix.common.api.INcApplicationContext;
import org.apache.asterix.common.messaging.CcIdentifiedMessage;
import org.apache.asterix.common.messaging.api.INcAddressedMessage;
import org.apache.asterix.common.utils.Partitions;
import org.apache.asterix.messaging.NCMessageBroker;
import org.apache.asterix.om.lazy.TypedRecordLazyVisitablePointable;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.runtime.schemainference.RowMetadata;
import org.apache.asterix.runtime.schemainference.RowTransformer;
import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.util.CleanupUtils;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.data.std.util.SerializableArrayBackedValueStorage;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.dataflow.std.file.IFileSplitProvider;
import org.apache.hyracks.storage.am.btree.impls.RangePredicate;
import org.apache.hyracks.storage.am.common.api.IIndexDataflowHelper;
import org.apache.hyracks.storage.am.common.dataflow.IndexDataflowHelperFactory;
import org.apache.hyracks.storage.am.common.impls.NoOpIndexAccessParameters;
import org.apache.hyracks.storage.am.common.util.ResourceReleaseUtils;
import org.apache.hyracks.storage.common.IIndexAccessor;
import org.apache.hyracks.storage.common.IIndexCursor;
import org.apache.hyracks.storage.common.MultiComparator;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import it.unimi.dsi.fastutil.ints.IntIterator;

/**
 * Asks one node for the schema of the records in its partitions of a dataset's sample index.
 */
public class SampleSchemaRequestMessage extends CcIdentifiedMessage implements INcAddressedMessage {

    private static final Logger LOGGER = LogManager.getLogger();
    private static final long serialVersionUID = 1L;
    private final long reqId;
    private final String collection;
    private final IFileSplitProvider splitProvider;
    private final IBinaryComparatorFactory[] comparatorFactories;
    private final int numPrimaryKeys;
    private final ARecordType itemType;

    public SampleSchemaRequestMessage(long reqId, String collection, IFileSplitProvider splitProvider,
            IBinaryComparatorFactory[] comparatorFactories, int numPrimaryKeys, ARecordType itemType) {
        this.reqId = reqId;
        this.collection = collection;
        this.splitProvider = splitProvider;
        this.comparatorFactories = comparatorFactories;
        this.numPrimaryKeys = numPrimaryKeys;
        this.itemType = itemType;
    }

    @Override
    public void handle(INcApplicationContext appCtx) throws HyracksDataException {
        SampleSchemaResponseMessage response;
        try {
            response = new SampleSchemaResponseMessage(reqId, collectSchema(appCtx), null);
        } catch (Throwable e) {
            // Throwable for the same reason as SchemaRequestMessage#handle: without a response the CC only times out
            LOGGER.info("failed to get sample schema of {}", collection, e);
            Throwable failure = e instanceof Error ? new HyracksDataException(e.toString(), e) : e;
            response = new SampleSchemaResponseMessage(reqId, null, failure);
        }
        NCMessageBroker messageBroker = (NCMessageBroker) appCtx.getServiceContext().getMessageBroker();
        try {
            messageBroker.sendMessageToPrimaryCC(response);
        } catch (Exception e) {
            LOGGER.info("failed to send sample schema to cc", e);
            throw HyracksDataException.create(e);
        }
    }

    /**
     * Builds one schema tree from every record of this node's sample partitions, seeded with the declared type so
     * that declared fields come first.
     *
     * @return the serialized tree, as {@link RowMetadata#serializeRowMetadata()} writes it
     */
    private SerializableArrayBackedValueStorage collectSchema(INcApplicationContext appCtx)
            throws HyracksDataException {
        RowMetadata rowMetadata = new RowMetadata();
        RowTransformer transformer = new RowTransformer(rowMetadata, rowMetadata.getRoot());
        transformer.transform(itemType, false);
        TypedRecordLazyVisitablePointable pointable = new TypedRecordLazyVisitablePointable(itemType);
        MultiComparator comparator = MultiComparator.create(comparatorFactories);
        RangePredicate fullScan = new RangePredicate(null, null, true, true, comparator, comparator, null, null);

        Partitions nodePartitions =
                appCtx.getMetadataProperties().getNodePartitions(appCtx.getServiceContext().getNodeId());
        IndexDataflowHelperFactory helperFactory =
                new IndexDataflowHelperFactory(appCtx.getStorageComponentProvider().getStorageManager(), splitProvider);
        Throwable failure = null;
        IntIterator partitions = nodePartitions.iterator();
        while (failure == null && partitions.hasNext()) {
            IIndexDataflowHelper helper = helperFactory.create(appCtx.getServiceContext(), partitions.nextInt());
            IIndexAccessor accessor = null;
            IIndexCursor cursor = null;
            try {
                helper.open();
                accessor = helper.getIndexInstance().createAccessor(NoOpIndexAccessParameters.INSTANCE);
                cursor = accessor.createSearchCursor(false);
                accessor.search(cursor, fullScan);
                while (cursor.hasNext()) {
                    cursor.next();
                    ITupleReference tuple = cursor.getTuple();
                    pointable.set(tuple.getFieldData(numPrimaryKeys), tuple.getFieldStart(numPrimaryKeys),
                            tuple.getFieldLength(numPrimaryKeys));
                    transformer.transform(pointable);
                }
            } catch (Throwable th) {
                failure = th;
            } finally {
                if (cursor != null) {
                    failure = ResourceReleaseUtils.close(cursor, failure);
                    failure = CleanupUtils.destroy(failure, cursor, accessor);
                }
                failure = ResourceReleaseUtils.close(helper, failure);
            }
        }
        if (failure != null) {
            throw HyracksDataException.create(failure);
        }
        return new SerializableArrayBackedValueStorage((ArrayBackedValueStorage) rowMetadata.serializeRowMetadata());
    }

    @Override
    public boolean isWhispered() {
        return true;
    }
}
