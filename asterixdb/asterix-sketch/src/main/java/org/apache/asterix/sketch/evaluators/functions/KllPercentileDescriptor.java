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
package org.apache.asterix.sketch.evaluators.functions;

import org.apache.asterix.common.annotations.MissingNullInOutFunction;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.formats.nontagged.SerializerDeserializerProvider;
import org.apache.asterix.om.base.ADouble;
import org.apache.asterix.om.base.AMutableDouble;
import org.apache.asterix.om.exceptions.ExceptionUtil;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.functions.IFunctionDescriptorFactory;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.EnumDeserializer;
import org.apache.asterix.om.types.hierachy.ATypeHierarchy;
import org.apache.asterix.runtime.evaluators.base.AbstractScalarFunctionDynamicDescriptor;
import org.apache.asterix.runtime.evaluators.common.ArgumentUtils;
import org.apache.asterix.runtime.evaluators.functions.PointableHelper;
import org.apache.asterix.runtime.exceptions.TypeMismatchException;
import org.apache.asterix.runtime.utils.DescriptorFactoryUtil;
import org.apache.asterix.sketch.evaluators.SketchFunctionTypeInferers;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.quantilescommon.QuantileSearchCriteria;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.api.context.IEvaluatorContext;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.ByteArrayPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.dataflow.common.data.accessors.IFrameTupleReference;

/**
 * kll-percentile(sketch, q), and array-kll-percentile for the array form: the value at percentile q (0 to 1) of a
 * serialized KLL sketch, as a double. Returns one of the input values converted to double, never an average of two; a
 * BIGINT beyond 2^53 can be rounded by that conversion. An empty sketch gives NULL, as {@code MEDIAN} over no rows
 * does. A NULL or MISSING argument gives NULL or MISSING. A q of another non-numeric type, or outside 0 to 1, gives
 * NULL with a warning, as other functions do for a bad argument.
 */
@MissingNullInOutFunction
public class KllPercentileDescriptor extends AbstractScalarFunctionDynamicDescriptor {

    private static final long serialVersionUID = 1L;
    public static final IFunctionDescriptorFactory FACTORY =
            DescriptorFactoryUtil.createFactory(() -> new KllPercentileDescriptor(BuiltinFunctions.KLL_PERCENTILE),
                    SketchFunctionTypeInferers.CHECK_CONSTANT_PERCENTILE);
    public static final IFunctionDescriptorFactory ARRAY_FACTORY = DescriptorFactoryUtil.createFactory(
            () -> new KllPercentileDescriptor(BuiltinFunctions.ARRAY_KLL_PERCENTILE),
            SketchFunctionTypeInferers.CHECK_CONSTANT_PERCENTILE);

    private final FunctionIdentifier identifier;
    private final FunctionIdentifier reportedFunction;

    private KllPercentileDescriptor(FunctionIdentifier identifier) {
        this.identifier = identifier;
        this.reportedFunction = getReportedFunction(identifier);
    }

    /** Returns the function the user called, which errors and warnings about {@code q} name. */
    public static FunctionIdentifier getReportedFunction(FunctionIdentifier readerFunction) {
        return BuiltinFunctions.ARRAY_KLL_PERCENTILE.equals(readerFunction) ? BuiltinFunctions.ARRAY_APPROX_PERCENTILE
                : BuiltinFunctions.APPROX_PERCENTILE;
    }

    /** Returns the name of {@link #getReportedFunction} as it is written in a query, such as approx_percentile. */
    public static String getReportedName(FunctionIdentifier readerFunction) {
        return getReportedFunction(readerFunction).getName().replace('-', '_');
    }

    @Override
    public IScalarEvaluatorFactory createEvaluatorFactory(final IScalarEvaluatorFactory[] args) {
        return new IScalarEvaluatorFactory() {
            private static final long serialVersionUID = 1L;

            @Override
            public IScalarEvaluator createScalarEvaluator(IEvaluatorContext ctx) throws HyracksDataException {
                return new IScalarEvaluator() {
                    private final IScalarEvaluator sketchEval = args[0].createScalarEvaluator(ctx);
                    private final IScalarEvaluator percentileEval = args[1].createScalarEvaluator(ctx);
                    private final IPointable sketchArg = new VoidPointable();
                    private final IPointable percentileArg = new VoidPointable();
                    private final ByteArrayPointable sketchBytes = new ByteArrayPointable();
                    private final ArrayBackedValueStorage resultStorage = new ArrayBackedValueStorage();
                    private final AMutableDouble aDouble = new AMutableDouble(0);
                    @SuppressWarnings("unchecked")
                    private final ISerializerDeserializer<ADouble> doubleSerde =
                            SerializerDeserializerProvider.INSTANCE.getSerializerDeserializer(BuiltinType.ADOUBLE);

                    @Override
                    public void evaluate(IFrameTupleReference tuple, IPointable result) throws HyracksDataException {
                        sketchEval.evaluate(tuple, sketchArg);
                        percentileEval.evaluate(tuple, percentileArg);
                        if (PointableHelper.checkAndSetMissingOrNull(result, sketchArg, percentileArg)) {
                            return;
                        }
                        byte[] data = sketchArg.getByteArray();
                        int offset = sketchArg.getStartOffset();
                        if (data[offset] != ATypeTag.SERIALIZED_BINARY_TYPE_TAG) {
                            throw new TypeMismatchException(sourceLoc, getIdentifier(), 0, data[offset],
                                    ATypeTag.SERIALIZED_BINARY_TYPE_TAG);
                        }
                        byte[] qData = percentileArg.getByteArray();
                        int qOffset = percentileArg.getStartOffset();
                        ATypeTag qTag = EnumDeserializer.ATYPETAGDESERIALIZER.deserialize(qData[qOffset]);
                        if (ATypeHierarchy.getTypeDomain(qTag) != ATypeHierarchy.Domain.NUMERIC) {
                            PointableHelper.setNull(result);
                            ExceptionUtil.warnTypeMismatch(ctx, sourceLoc, reportedFunction, qData[qOffset], 1,
                                    ArgumentUtils.NUMERIC_TYPES);
                            return;
                        }
                        double q = ATypeHierarchy.getDoubleValue(reportedFunction.getName(), 1, qData, qOffset);
                        // a constant q, or a statement parameter, was already checked when the query was compiled
                        if (!KllSketchUtil.isValidPercentile(q)) {
                            PointableHelper.setNull(result);
                            IWarningCollector warningCollector = ctx.getWarningCollector();
                            if (warningCollector.shouldWarn()) {
                                warningCollector.warn(Warning.of(sourceLoc, ErrorCode.VALUE_OUT_OF_RANGE,
                                        getReportedName(identifier), ExceptionUtil.indexToPosition(1), 0, 1, q));
                            }
                            return;
                        }
                        sketchBytes.set(data, offset + 1, sketchArg.getLength() - 1);
                        KllDoublesSketch sketch = KllSketchUtil.wrap(sketchBytes.getByteArray(),
                                sketchBytes.getContentStartOffset(), sketchBytes.getContentLength());
                        // the library throws on an empty sketch
                        if (sketch.isEmpty()) {
                            PointableHelper.setNull(result);
                            return;
                        }
                        try {
                            aDouble.setValue(sketch.getQuantile(q, QuantileSearchCriteria.INCLUSIVE));
                        } catch (RuntimeException e) {
                            throw HyracksDataException.create(e);
                        }
                        resultStorage.reset();
                        doubleSerde.serialize(aDouble, resultStorage.getDataOutput());
                        result.set(resultStorage);
                    }
                };
            }
        };
    }

    @Override
    public FunctionIdentifier getIdentifier() {
        return identifier;
    }
}
