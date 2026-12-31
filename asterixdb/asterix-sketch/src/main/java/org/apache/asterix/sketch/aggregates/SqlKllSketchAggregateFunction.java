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
package org.apache.asterix.sketch.aggregates;

import org.apache.asterix.om.exceptions.ExceptionUtil;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.EnumDeserializer;
import org.apache.asterix.om.types.hierachy.ATypeHierarchy;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.api.context.IEvaluatorContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;
import org.apache.hyracks.dataflow.common.data.accessors.IFrameTupleReference;

/**
 * Builds a KLL sketch from numbers. Every value that is not a number, NULL and MISSING included, is skipped without a
 * warning, as {@code MEDIAN} does. The library itself skips NaN.
 */
public class SqlKllSketchAggregateFunction extends AbstractSketchAggregateFunction {
    private final IScalarEvaluator eval;
    private final IPointable inputVal = new VoidPointable();
    private final KllDoublesSketch sketch;
    private final IEvaluatorContext context;
    private boolean warned;

    public SqlKllSketchAggregateFunction(IScalarEvaluatorFactory[] args, IEvaluatorContext context,
            SourceLocation sourceLoc, int k) throws HyracksDataException {
        super(sourceLoc);
        this.eval = args[0].createScalarEvaluator(context);
        this.context = context;
        this.sketch = KllDoublesSketch.newHeapInstance(k);
    }

    @Override
    public void init() throws HyracksDataException {
        sketch.reset();
        warned = false;
    }

    @Override
    public void step(IFrameTupleReference tuple) throws HyracksDataException {
        eval.evaluate(tuple, inputVal);
        byte[] data = inputVal.getByteArray();
        int offset = inputVal.getStartOffset();
        ATypeTag typeTag = EnumDeserializer.ATYPETAGDESERIALIZER.deserialize(data[offset]);
        if (ATypeHierarchy.getTypeDomain(typeTag) != ATypeHierarchy.Domain.NUMERIC) {
            // once per group, as SUM does; NULL and MISSING are skipped silently
            if (!warned && typeTag != ATypeTag.NULL && typeTag != ATypeTag.MISSING && typeTag != ATypeTag.SYSTEM_NULL) {
                warned = true;
                ExceptionUtil.warnUnsupportedType(context, sourceLoc, BuiltinFunctions.APPROX_PERCENTILE.getName(),
                        typeTag);
            }
            return;
        }
        sketch.update(ATypeHierarchy.getDoubleValue(BuiltinFunctions.APPROX_PERCENTILE.getName(), 0, data, offset));
    }

    @Override
    protected int writeSketch() {
        // toByteArray() is the only way to get the compact form of a heap sketch, so that array is copied into the
        // reused buffer
        byte[] bytes = sketch.toByteArray();
        buffer(bytes.length).putByteArray(0, bytes, 0, bytes.length);
        return bytes.length;
    }
}
