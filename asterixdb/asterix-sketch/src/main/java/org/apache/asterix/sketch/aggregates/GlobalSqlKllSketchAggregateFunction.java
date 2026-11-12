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

import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.exceptions.TypeMismatchException;
import org.apache.asterix.sketch.evaluators.functions.KllSketchUtil;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.api.context.IEvaluatorContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.ByteArrayPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;
import org.apache.hyracks.dataflow.common.data.accessors.IFrameTupleReference;

/**
 * Merges KLL sketches ({@code binary} values) into one; used for both the intermediate and the global step. NULL,
 * MISSING and SYSTEM_NULL inputs are skipped, since they mean "no sketch from this input".
 */
public class GlobalSqlKllSketchAggregateFunction extends AbstractSketchAggregateFunction {
    private final IScalarEvaluator eval;
    private final IPointable inputVal = new VoidPointable();
    private final ByteArrayPointable sketchBytes = new ByteArrayPointable();
    private final KllDoublesSketch sketch;

    public GlobalSqlKllSketchAggregateFunction(IScalarEvaluatorFactory[] args, IEvaluatorContext context,
            SourceLocation sourceLoc, int k) throws HyracksDataException {
        super(sourceLoc);
        this.eval = args[0].createScalarEvaluator(context);
        this.sketch = KllDoublesSketch.newHeapInstance(k);
    }

    @Override
    public void init() throws HyracksDataException {
        sketch.reset();
    }

    @Override
    public void step(IFrameTupleReference tuple) throws HyracksDataException {
        eval.evaluate(tuple, inputVal);
        byte[] data = inputVal.getByteArray();
        int offset = inputVal.getStartOffset();
        byte tag = data[offset];
        if (tag == ATypeTag.SERIALIZED_BINARY_TYPE_TAG) {
            sketchBytes.set(data, offset + 1, inputVal.getLength() - 1);
            KllDoublesSketch partial = KllSketchUtil.wrap(sketchBytes.getByteArray(),
                    sketchBytes.getContentStartOffset(), sketchBytes.getContentLength());
            try {
                sketch.merge(partial);
            } catch (RuntimeException e) {
                throw HyracksDataException.create(e);
            }
        } else if (tag != ATypeTag.SERIALIZED_MISSING_TYPE_TAG && tag != ATypeTag.SERIALIZED_NULL_TYPE_TAG
                && tag != ATypeTag.SERIALIZED_SYSTEM_NULL_TYPE_TAG) {
            throw new TypeMismatchException(sourceLoc, BuiltinFunctions.GLOBAL_SQL_KLL_SKETCH, 0, tag,
                    ATypeTag.SERIALIZED_BINARY_TYPE_TAG);
        }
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
