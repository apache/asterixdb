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

import org.apache.asterix.formats.nontagged.SerializerDeserializerProvider;
import org.apache.asterix.om.base.ADouble;
import org.apache.asterix.om.base.AMutableDouble;
import org.apache.asterix.om.exceptions.ExceptionUtil;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.BuiltinType;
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

public class SparseVectorDotProductEvaluator implements IScalarEvaluator {

    private final IEvaluatorContext ctx;
    private final SourceLocation sourceLoc;
    private final IScalarEvaluator arg0Eval;
    private final IScalarEvaluator arg1Eval;
    private final IPointable arg0 = new VoidPointable();
    private final IPointable arg1 = new VoidPointable();
    private final SparseVectorDotProduct dotProduct;

    private final ArrayBackedValueStorage resultStorage = new ArrayBackedValueStorage();
    private final AMutableDouble aDouble = new AMutableDouble(0);
    @SuppressWarnings("unchecked")
    private final ISerializerDeserializer<ADouble> doubleSerde =
            SerializerDeserializerProvider.INSTANCE.getSerializerDeserializer(BuiltinType.ADOUBLE);

    public SparseVectorDotProductEvaluator(IScalarEvaluatorFactory arg0Factory, IScalarEvaluatorFactory arg1Factory,
            IEvaluatorContext ctx, ARecordType arg0RecType, ARecordType arg1RecType, SourceLocation sourceLoc)
            throws HyracksDataException {
        this.ctx = ctx;
        this.sourceLoc = sourceLoc;
        arg0Eval = arg0Factory.createScalarEvaluator(ctx);
        arg1Eval = arg1Factory.createScalarEvaluator(ctx);
        dotProduct = new SparseVectorDotProduct(arg0RecType, arg1RecType, BuiltinFunctions.SPARSE_VECTOR_SIMILARITY,
                sourceLoc);
    }

    @Override
    public void evaluate(IFrameTupleReference tuple, IPointable result) throws HyracksDataException {
        arg0Eval.evaluate(tuple, arg0);
        arg1Eval.evaluate(tuple, arg1);
        if (PointableHelper.checkAndSetMissingOrNull(result, arg0, arg1) || !dotProduct.compute(arg0, arg1, result)) {
            return;
        }
        double value = dotProduct.getValue();
        // Like vector_distance, returns NULL instead of NaN.
        if (Double.isNaN(value)) {
            ExceptionUtil.warnFunctionEvalFailed(ctx, sourceLoc, BuiltinFunctions.SPARSE_VECTOR_SIMILARITY,
                    "the sparse vector dot product overflows to infinities of both signs");
            PointableHelper.setNull(result);
            return;
        }
        resultStorage.reset();
        aDouble.setValue(value);
        try {
            doubleSerde.serialize(aDouble, resultStorage.getDataOutput());
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
        result.set(resultStorage);
    }
}
