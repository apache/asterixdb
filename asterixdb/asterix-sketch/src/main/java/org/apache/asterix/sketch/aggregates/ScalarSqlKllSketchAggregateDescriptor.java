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
import org.apache.asterix.om.functions.IFunctionDescriptorFactory;
import org.apache.asterix.om.typecomputer.impl.TypeComputeUtils;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.runtime.aggregates.scalar.AbstractScalarAggregateDescriptor;
import org.apache.asterix.runtime.utils.DescriptorFactoryUtil;
import org.apache.asterix.sketch.evaluators.SketchFunctionTypeInferers;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;

/**
 * Scalar form of the KLL sketch aggregate: builds a sketch from the items of an array.
 */
public class ScalarSqlKllSketchAggregateDescriptor extends AbstractScalarAggregateDescriptor {
    private static final long serialVersionUID = 1L;
    public static final IFunctionDescriptorFactory FACTORY = DescriptorFactoryUtil.createFactory(
            ScalarSqlKllSketchAggregateDescriptor::new, SketchFunctionTypeInferers.SET_ARGUMENT_TYPE_AND_KLL_K);

    private ScalarSqlKllSketchAggregateDescriptor() {
        super(SqlKllSketchAggregateDescriptor.FACTORY);
    }

    @Override
    public void setImmutableStates(Object... states) {
        super.setImmutableStates(states);
        aggFuncDesc.setImmutableStates(getItemType((IAType) states[0]), states[1]);
    }

    private static IAType getItemType(IAType listType) {
        IAType itemType = TypeComputeUtils.extractListItemType(listType);
        return itemType != null ? itemType : BuiltinType.ANY;
    }

    @Override
    public FunctionIdentifier getIdentifier() {
        return BuiltinFunctions.SCALAR_SQL_KLL_SKETCH;
    }

    // array_approx_percentile(x, q) is rewritten to array-kll-percentile(sql-kll-sketch(x), q), so mapping this
    // function's name to array-kll-sketch, as the superclass does for sql-X, would name a function nobody called
    @Override
    protected FunctionIdentifier getCalledIdentifier() {
        return BuiltinFunctions.ARRAY_APPROX_PERCENTILE;
    }
}
