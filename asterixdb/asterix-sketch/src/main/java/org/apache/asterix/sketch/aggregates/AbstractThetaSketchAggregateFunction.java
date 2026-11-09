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

import java.nio.ByteOrder;

import org.apache.asterix.formats.nontagged.SerializerDeserializerProvider;
import org.apache.asterix.om.base.ABinary;
import org.apache.asterix.om.base.AMutableBinary;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.runtime.aggregates.std.AbstractAggregateFunction;
import org.apache.datasketches.memory.WritableMemory;
import org.apache.datasketches.theta.CompactSketch;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;

/**
 * Base of the theta sketch aggregate steps: every step returns its sketch as a {@code binary} value, so a partial
 * result and a final result look the same. The sketch is written into a buffer that is reused from group to group.
 */
public abstract class AbstractThetaSketchAggregateFunction extends AbstractAggregateFunction {
    @SuppressWarnings("unchecked")
    private final ISerializerDeserializer<ABinary> binarySerde =
            SerializerDeserializerProvider.INSTANCE.getSerializerDeserializer(BuiltinType.ABINARY);
    private final AMutableBinary binary = new AMutableBinary(null, 0, 0);
    private final ArrayBackedValueStorage resultStorage = new ArrayBackedValueStorage();
    private byte[] buffer = new byte[0];
    private WritableMemory bufferMemory;

    protected AbstractThetaSketchAggregateFunction(SourceLocation sourceLoc) {
        super(sourceLoc);
    }

    /** Writes the sketch of the current group, in compact form, into memory returned by {@link #buffer(int)}. */
    protected abstract CompactSketch writeSketch();

    /** Returns memory of at least {@code bytes} bytes to write the sketch into; it is reused by the next group. */
    protected final WritableMemory buffer(int bytes) {
        if (buffer.length < bytes) {
            buffer = new byte[bytes];
            // a view over the buffer, without copying it, for the library to write the sketch into; the library
            // reads and writes sketches in little-endian order
            bufferMemory = WritableMemory.writableWrap(buffer, ByteOrder.LITTLE_ENDIAN);
        }
        return bufferMemory;
    }

    @Override
    public void finish(IPointable result) throws HyracksDataException {
        // writeSketch() may grow the buffer, so it runs before the buffer is read; getCurrentBytes() is how many
        // bytes of the buffer the written sketch uses
        int length = writeSketch().getCurrentBytes();
        binary.setValue(buffer, 0, length);
        resultStorage.reset();
        binarySerde.serialize(binary, resultStorage.getDataOutput());
        result.set(resultStorage);
    }

    @Override
    public void finishPartial(IPointable result) throws HyracksDataException {
        finish(result);
    }
}
