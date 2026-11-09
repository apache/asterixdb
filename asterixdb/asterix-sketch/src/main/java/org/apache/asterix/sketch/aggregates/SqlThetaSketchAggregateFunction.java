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

import org.apache.asterix.dataflow.data.common.TaggedValueReference;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.EnumDeserializer;
import org.apache.asterix.om.types.IAType;
import org.apache.datasketches.theta.CompactSketch;
import org.apache.datasketches.theta.UpdateSketch;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.api.context.IEvaluatorContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;
import org.apache.hyracks.dataflow.common.data.accessors.IFrameTupleReference;

/**
 * Builds a theta sketch from raw values. NULL, MISSING and SYSTEM_NULL are skipped, as in {@code COUNT(DISTINCT)};
 * every other value, of any type, is counted, encoded by {@link SketchValueEncoder} so that values the engine
 * considers equal are counted once.
 */
public class SqlThetaSketchAggregateFunction extends AbstractThetaSketchAggregateFunction {
    private final IScalarEvaluator eval;
    private final IAType argType;
    private final IPointable inputVal = new VoidPointable();
    private final TaggedValueReference value = new TaggedValueReference();
    private final SketchValueEncoder encoder = new SketchValueEncoder();
    private final UpdateSketch sketch;

    public SqlThetaSketchAggregateFunction(IScalarEvaluatorFactory[] args, IEvaluatorContext context,
            SourceLocation sourceLoc, IAType argType, int k) throws HyracksDataException {
        super(sourceLoc);
        this.eval = args[0].createScalarEvaluator(context);
        this.argType = argType;
        // one sketch per instance, reused for every group; it uses the library's default seed, which every sketch
        // that is merged with it must share
        this.sketch = UpdateSketch.builder().setNominalEntries(k).build();
    }

    @Override
    public void init() throws HyracksDataException {
        // empties the sketch for the next group instead of creating a new one
        sketch.reset();
    }

    @Override
    public void step(IFrameTupleReference tuple) throws HyracksDataException {
        eval.evaluate(tuple, inputVal);
        byte[] data = inputVal.getByteArray();
        int offset = inputVal.getStartOffset();
        ATypeTag typeTag = EnumDeserializer.ATYPETAGDESERIALIZER.deserialize(data[offset]);
        if (typeTag == ATypeTag.NULL || typeTag == ATypeTag.MISSING || typeTag == ATypeTag.SYSTEM_NULL) {
            return;
        }
        value.set(data, offset + 1, inputVal.getLength() - 1, typeTag);
        // the library hashes the bytes right away and does not keep the array, which the encoder reuses
        sketch.update(encoder.encode(argType, value));
    }

    @Override
    protected CompactSketch writeSketch() {
        // While values are added, the sketch keeps up to about 2 * K hashes before it trims itself, and compact()
        // writes every hash it holds. rebuild() trims the stored hashes (it does not read the input again) to K
        // rounded up to a power of two, so the sketch written here holds at most that many hashes (8 bytes each, plus
        // a 24-byte header): up to about half the size it would be otherwise. That shrinks what is sent to the merge
        // step and what compact() sorts, for one extra trim per group. The library has no public way to cut the
        // hashes without it.
        sketch.rebuild();
        // writes the sketch sorted, so the merge step can stop early, straight into the reused buffer;
        // getCompactBytes() is the exact size it needs
        return sketch.compact(true, buffer(sketch.getCompactBytes()));
    }
}
