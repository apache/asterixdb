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
package org.apache.asterix.dataflow.data.common;

import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.storage.am.lsm.invertedindex.fulltext.TokenizerCategory;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.IBinaryTokenizer;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.IToken;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.SparseVectorToken;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.TokenizerInfo.TokenizerType;

public class SparseVectorTokenizer implements IBinaryTokenizer {

    private final SparseVectorAccessor vector;
    private final SparseVectorToken token = new SparseVectorToken();

    private final SortedSparseVector sorted = new SortedSparseVector();
    private int tokenCount;
    private int itemIndex;

    public SparseVectorTokenizer(ARecordType recordType) {
        this.vector = new SparseVectorAccessor(recordType);
    }

    @Override
    public void reset(byte[] data, int start, int length) throws HyracksDataException {
        tokenCount = 0;
        itemIndex = 0;
        if (data[start] == ATypeTag.SERIALIZED_MISSING_TYPE_TAG || data[start] == ATypeTag.SERIALIZED_NULL_TYPE_TAG) {
            return;
        }
        if (data[start] != ATypeTag.SERIALIZED_RECORD_TYPE_TAG) {
            throw new RuntimeDataException(ErrorCode.INVALID_FORMAT, "sparse vector", "expected an object");
        }
        switch (vector.reset(data, start, length)) {
            case MISSING:
            case NULL:
                return;
            case NOT_A_LIST:
                throw new RuntimeDataException(ErrorCode.INVALID_FORMAT, "sparse vector",
                        "'indices' and 'values' must be arrays");
            case LENGTH_MISMATCH:
                throw new RuntimeDataException(ErrorCode.INVALID_FORMAT, "sparse vector",
                        "indices and values arrays must have equal length");
            default:
                break;
        }
        if (!sorted.reset(vector)) {
            throw new RuntimeDataException(ErrorCode.INVALID_FORMAT, "sparse vector",
                    "'values' field: values must be finite numbers");
        }
        tokenCount = sorted.size();
    }

    @Override
    public boolean hasNext() {
        return itemIndex < tokenCount;
    }

    @Override
    public void next() {
        token.set(sorted.getDimension(itemIndex), sorted.getWeight(itemIndex));
        itemIndex++;
    }

    @Override
    public IToken getToken() {
        return token;
    }

    @Override
    public short getTokensCount() {
        // Only used by length-partitioned indexes.
        return (short) Math.min(tokenCount, Short.MAX_VALUE);
    }

    @Override
    public TokenizerType getTokenizerType() {
        return TokenizerType.LIST;
    }

    @Override
    public TokenizerCategory getTokenizerCategory() {
        return TokenizerCategory.WORD;
    }
}
