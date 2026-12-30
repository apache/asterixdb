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

import java.io.Serial;

import org.apache.asterix.dataflow.data.common.SparseVectorTokenizer;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.functions.IFunctionDescriptorFactory;
import org.apache.asterix.om.typecomputer.impl.TypeComputeUtils;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.utils.RecordUtil;
import org.apache.asterix.runtime.evaluators.base.AbstractScalarFunctionDynamicDescriptor;
import org.apache.asterix.runtime.functions.FunctionTypeInferers;
import org.apache.asterix.runtime.utils.DescriptorFactoryUtil;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.api.context.IEvaluatorContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.dataflow.common.data.accessors.IFrameTupleReference;

/**
 * Returns its argument if a sparse vector index can index it, and fails otherwise.
 */
public class SparseVectorKeyCheckDescriptor extends AbstractScalarFunctionDynamicDescriptor {

    @Serial
    private static final long serialVersionUID = 1L;

    public static final IFunctionDescriptorFactory FACTORY = DescriptorFactoryUtil
            .createFactory(SparseVectorKeyCheckDescriptor::new, FunctionTypeInferers.SET_ARGUMENTS_TYPE);

    private ARecordType argRecType = RecordUtil.FULLY_OPEN_RECORD_TYPE;

    @Override
    public void setImmutableStates(Object... states) {
        ARecordType recordType = TypeComputeUtils.extractRecordType((IAType) states[0]);
        argRecType = recordType != null ? recordType : RecordUtil.FULLY_OPEN_RECORD_TYPE;
    }

    @Override
    public IScalarEvaluatorFactory createEvaluatorFactory(final IScalarEvaluatorFactory[] args) {
        final ARecordType capturedArgRecType = argRecType;
        return new IScalarEvaluatorFactory() {
            @Serial
            private static final long serialVersionUID = 1L;

            @Override
            public IScalarEvaluator createScalarEvaluator(IEvaluatorContext ctx) throws HyracksDataException {
                IScalarEvaluator argEval = args[0].createScalarEvaluator(ctx);
                SparseVectorTokenizer tokenizer = new SparseVectorTokenizer(capturedArgRecType);
                return new IScalarEvaluator() {
                    @Override
                    public void evaluate(IFrameTupleReference tuple, IPointable result) throws HyracksDataException {
                        argEval.evaluate(tuple, result);
                        tokenizer.reset(result.getByteArray(), result.getStartOffset(), result.getLength());
                    }
                };
            }
        };
    }

    @Override
    public FunctionIdentifier getIdentifier() {
        return BuiltinFunctions.SPARSE_VECTOR_KEY_CHECK;
    }
}
