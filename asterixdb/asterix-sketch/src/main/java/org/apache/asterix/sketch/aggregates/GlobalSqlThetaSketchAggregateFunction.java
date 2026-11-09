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
import org.apache.asterix.sketch.evaluators.functions.ThetaSketchUtil;
import org.apache.datasketches.theta.CompactSketch;
import org.apache.datasketches.theta.SetOperation;
import org.apache.datasketches.theta.Union;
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
 * Merges theta sketches ({@code binary} values) into one; used for both the intermediate and the global step. NULL,
 * MISSING and SYSTEM_NULL inputs are skipped, since they mean "no sketch from this input". The merged sketch keeps at
 * most K entries.
 */
public class GlobalSqlThetaSketchAggregateFunction extends AbstractThetaSketchAggregateFunction {
    private final IScalarEvaluator eval;
    private final IPointable inputVal = new VoidPointable();
    private final ByteArrayPointable sketch = new ByteArrayPointable();
    private final Union union;

    public GlobalSqlThetaSketchAggregateFunction(IScalarEvaluatorFactory[] args, IEvaluatorContext context,
            SourceLocation sourceLoc, int k) throws HyracksDataException {
        super(sourceLoc);
        this.eval = args[0].createScalarEvaluator(context);
        // the same K as the sketches it merges, so the merged sketch keeps the same accuracy
        this.union = SetOperation.builder().setNominalEntries(k).buildUnion();
    }

    @Override
    public void init() throws HyracksDataException {
        // empties the union for the next group instead of creating a new one
        union.reset();
    }

    @Override
    public void step(IFrameTupleReference tuple) throws HyracksDataException {
        eval.evaluate(tuple, inputVal);
        byte[] data = inputVal.getByteArray();
        int offset = inputVal.getStartOffset();
        byte tag = data[offset];
        if (tag == ATypeTag.SERIALIZED_BINARY_TYPE_TAG) {
            sketch.set(data, offset + 1, inputVal.getLength() - 1);
            try {
                // reads the sketch in place, without copying it
                union.union(ThetaSketchUtil.wrap(sketch.getByteArray(), sketch.getContentStartOffset(),
                        sketch.getContentLength()));
            } catch (RuntimeException e) {
                throw HyracksDataException.create(e);
            }
        } else if (tag != ATypeTag.SERIALIZED_MISSING_TYPE_TAG && tag != ATypeTag.SERIALIZED_NULL_TYPE_TAG
                && tag != ATypeTag.SERIALIZED_SYSTEM_NULL_TYPE_TAG) {
            throw new TypeMismatchException(sourceLoc, BuiltinFunctions.GLOBAL_SQL_THETA_SKETCH, 0, tag,
                    ATypeTag.SERIALIZED_BINARY_TYPE_TAG);
        }
    }

    @Override
    protected CompactSketch writeSketch() {
        // writes the merged sketch, trimmed to K and sorted, into the reused buffer; the union's own size (its hash
        // table) is at least the size of its result
        return union.getResult(true, buffer(union.getCurrentBytes()));
    }
}
