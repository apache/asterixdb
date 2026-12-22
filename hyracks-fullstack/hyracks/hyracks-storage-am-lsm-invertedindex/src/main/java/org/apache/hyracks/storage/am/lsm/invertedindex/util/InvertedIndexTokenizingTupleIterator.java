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

package org.apache.hyracks.storage.am.lsm.invertedindex.util;

import java.io.IOException;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.dataflow.common.comm.io.ArrayTupleBuilder;
import org.apache.hyracks.dataflow.common.comm.io.ArrayTupleReference;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.storage.am.lsm.invertedindex.fulltext.IFullTextConfigEvaluator;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.IBinaryTokenizer;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.IToken;
import org.apache.hyracks.storage.am.lsm.invertedindex.tokenizers.IWeightedToken;

// TODO: We can possibly avoid copying the data into a new tuple here.
public class InvertedIndexTokenizingTupleIterator {
    // Field that is expected to be tokenized.
    protected final int DOC_FIELD_INDEX = 0;

    protected final int invListFieldCount;
    protected final ArrayTupleBuilder tupleBuilder;
    protected final ArrayTupleReference tupleReference;
    protected final IFullTextConfigEvaluator fullTextConfigEvaluator;
    protected ITupleReference inputTuple;

    public InvertedIndexTokenizingTupleIterator(int tokensFieldCount, int invListFieldCount, IBinaryTokenizer tokenizer,
            IFullTextConfigEvaluator fullTextConfigEvaluator) {
        this.invListFieldCount = invListFieldCount;
        this.tupleBuilder = new ArrayTupleBuilder(tokensFieldCount + invListFieldCount);
        this.tupleReference = new ArrayTupleReference();
        this.fullTextConfigEvaluator = fullTextConfigEvaluator;

        // ToDo: check the codes in upper layer to see if we can remove tokenizer to use fullTextConfig instead
        this.fullTextConfigEvaluator.setTokenizer(tokenizer);
    }

    public void reset(ITupleReference inputTuple) throws HyracksDataException {
        this.inputTuple = inputTuple;
        fullTextConfigEvaluator.reset(inputTuple.getFieldData(DOC_FIELD_INDEX),
                inputTuple.getFieldStart(DOC_FIELD_INDEX), inputTuple.getFieldLength(DOC_FIELD_INDEX));
    }

    public boolean hasNext() {
        return fullTextConfigEvaluator.hasNext();
    }

    public void next() throws HyracksDataException {
        fullTextConfigEvaluator.next();
        IToken token = fullTextConfigEvaluator.getToken();

        tupleBuilder.reset();
        try {
            // Add token field.
            token.serializeToken(tupleBuilder.getFieldData());
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
        tupleBuilder.addFieldEndOffset();

        if (token instanceof IWeightedToken wt) {
            addInvertedListFields(invListFieldCount - 1);
            try {
                tupleBuilder.getDataOutput().writeDouble(wt.getWeight());
                tupleBuilder.addFieldEndOffset();
            } catch (IOException e) {
                throw HyracksDataException.create(e);
            }
        } else {
            addInvertedListFields(invListFieldCount);
        }

        // Reset tuple reference for insert operation.
        tupleReference.reset(tupleBuilder.getFieldEndOffsets(), tupleBuilder.getByteArray());
    }

    private void addInvertedListFields(int fieldCount) throws HyracksDataException {
        // Add inverted-list element fields.
        for (int i = 0; i < fieldCount; i++) {
            tupleBuilder.addField(inputTuple.getFieldData(i + 1), inputTuple.getFieldStart(i + 1),
                    inputTuple.getFieldLength(i + 1));
        }
    }

    public ITupleReference getTuple() {
        return tupleReference;
    }
}
