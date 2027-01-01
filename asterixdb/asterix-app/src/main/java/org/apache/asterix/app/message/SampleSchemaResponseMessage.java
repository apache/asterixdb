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
import org.apache.asterix.common.messaging.api.ICCMessageBroker;
import org.apache.asterix.common.messaging.api.ICCMessageBroker.ResponseState;
import org.apache.asterix.common.messaging.api.ICcAddressedMessage;
import org.apache.asterix.common.messaging.api.INcResponse;
import org.apache.asterix.runtime.schemainference.RowMetadata;
import org.apache.asterix.runtime.schemainference.RowSchemaTransformer;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.data.std.util.SerializableArrayBackedValueStorage;

/**
 * One node's schema of a dataset's sample; responses are merged as they arrive. The order of undeclared fields
 * follows whichever response is merged first, so it can differ between calls when nodes saw fields in a different
 * order; declared fields always come first.
 */
public class SampleSchemaResponseMessage implements ICcAddressedMessage, INcResponse {

    private static final long serialVersionUID = 1L;
    private final long reqId;
    private final SerializableArrayBackedValueStorage serializedRowMetadata;
    private final Throwable failure;

    public SampleSchemaResponseMessage(long reqId, SerializableArrayBackedValueStorage serializedRowMetadata,
            Throwable failure) {
        this.reqId = reqId;
        this.serializedRowMetadata = serializedRowMetadata;
        this.failure = failure;
    }

    @Override
    public void handle(ICcApplicationContext appCtx) {
        ICCMessageBroker broker = (ICCMessageBroker) appCtx.getServiceContext().getMessageBroker();
        broker.respond(reqId, this);
    }

    @Override
    public void setResult(MutablePair<ResponseState, Object> result) {
        if (result.getKey() == ResponseState.FAILURE) {
            return;
        }
        if (failure != null) {
            result.setLeft(ResponseState.FAILURE);
            result.setRight(failure);
            return;
        }
        if (result.getKey() == ResponseState.UNINITIALIZED) {
            result.setLeft(ResponseState.SUCCESS);
            result.setRight(serializedRowMetadata);
            return;
        }
        try {
            result.setRight(merge((SerializableArrayBackedValueStorage) result.getRight(), serializedRowMetadata));
        } catch (HyracksDataException e) {
            result.setLeft(ResponseState.FAILURE);
            result.setRight(e);
        }
    }

    private static SerializableArrayBackedValueStorage merge(SerializableArrayBackedValueStorage target,
            SerializableArrayBackedValueStorage toMerge) throws HyracksDataException {
        RowMetadata merged = new RowMetadata();
        RowSchemaTransformer transformer = new RowSchemaTransformer(merged, merged.getRoot());
        transformer.transform(target.getStorage());
        transformer.transform(toMerge.getStorage());
        return new SerializableArrayBackedValueStorage((ArrayBackedValueStorage) merged.serializeRowMetadata());
    }

    @Override
    public boolean isWhispered() {
        return true;
    }
}
