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
package org.apache.asterix.runtime.evaluators.functions.sparsevector;

import java.io.IOException;

import org.apache.asterix.builders.OrderedListBuilder;
import org.apache.asterix.dataflow.data.nontagged.comparators.ComparatorUtil;
import org.apache.asterix.dataflow.data.nontagged.serde.ADoubleSerializerDeserializer;
import org.apache.asterix.formats.nontagged.SerializerDeserializerProvider;
import org.apache.asterix.om.base.ABoolean;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.types.AOrderedListType;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.hierachy.ATypeHierarchy;
import org.apache.asterix.runtime.evaluators.functions.PointableHelper;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.api.context.IEvaluatorContext;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.dataflow.common.data.accessors.IFrameTupleReference;

/**
 * Evaluates {@code sparse-vector-dot-product-check(v1, v2, threshold[, topK])} to {@code [score >= threshold, score]}.
 * Only the index search uses topK.
 */
public class SparseVectorDotProductCheckEvaluator implements IScalarEvaluator {

    private static final AOrderedListType LIST_TYPE = new AOrderedListType(BuiltinType.ANY, "list");

    private final SparseVectorDotProductEvaluator dotProduct;
    private final IScalarEvaluator threshEval;
    private final IPointable scorePtr = new VoidPointable();
    private final IPointable threshPtr = new VoidPointable();

    private final OrderedListBuilder listBuilder = new OrderedListBuilder();
    private final ArrayBackedValueStorage inputVal = new ArrayBackedValueStorage();
    private final ArrayBackedValueStorage resultStorage = new ArrayBackedValueStorage();

    @SuppressWarnings("unchecked")
    private final ISerializerDeserializer<ABoolean> booleanSerde =
            SerializerDeserializerProvider.INSTANCE.getSerializerDeserializer(BuiltinType.ABOOLEAN);

    public SparseVectorDotProductCheckEvaluator(IScalarEvaluatorFactory[] args, IEvaluatorContext ctx,
            ARecordType arg0RecType, ARecordType arg1RecType, SourceLocation sourceLoc) throws HyracksDataException {
        dotProduct = new SparseVectorDotProductEvaluator(args[0], args[1], ctx, arg0RecType, arg1RecType, sourceLoc);
        threshEval = args[2].createScalarEvaluator(ctx);
    }

    @Override
    public void evaluate(IFrameTupleReference tuple, IPointable result) throws HyracksDataException {
        dotProduct.evaluate(tuple, scorePtr);
        if (PointableHelper.checkAndSetMissingOrNull(result, scorePtr)) {
            return;
        }
        threshEval.evaluate(tuple, threshPtr);
        if (PointableHelper.checkAndSetMissingOrNull(result, threshPtr)) {
            return;
        }
        double score = ADoubleSerializerDeserializer.getDouble(scorePtr.getByteArray(), scorePtr.getStartOffset() + 1);
        double threshold = ATypeHierarchy.getDoubleValue(BuiltinFunctions.SPARSE_VECTOR_DOT_PRODUCT_CHECK.getName(), 2,
                threshPtr.getByteArray(), threshPtr.getStartOffset());
        writeResult(ComparatorUtil.compareDoubles(score, threshold) >= 0, scorePtr, result);
    }

    private void writeResult(boolean matches, IPointable score, IPointable result) throws HyracksDataException {
        try {
            resultStorage.reset();
            listBuilder.reset(LIST_TYPE);
            inputVal.reset();
            booleanSerde.serialize(matches ? ABoolean.TRUE : ABoolean.FALSE, inputVal.getDataOutput());
            listBuilder.addItem(inputVal);
            listBuilder.addItem(score);
            listBuilder.write(resultStorage.getDataOutput(), true);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
        result.set(resultStorage);
    }
}
