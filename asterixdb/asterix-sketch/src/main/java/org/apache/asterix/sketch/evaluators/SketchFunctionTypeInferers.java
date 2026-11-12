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
package org.apache.asterix.sketch.evaluators;

import org.apache.asterix.common.config.OptimizationConfUtil;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.om.base.ADouble;
import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.om.exceptions.ExceptionUtil;
import org.apache.asterix.om.functions.IFunctionTypeInferer;
import org.apache.asterix.om.typecomputer.impl.TypeComputeUtils;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.types.hierachy.ATypeHierarchy;
import org.apache.asterix.om.utils.ConstantExpressionUtil;
import org.apache.asterix.sketch.evaluators.functions.KllPercentileDescriptor;
import org.apache.asterix.sketch.evaluators.functions.KllSketchUtil;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.api.exceptions.HyracksDataException;

public class SketchFunctionTypeInferers {

    /**
     * Passes each theta sketch function its argument type and K. K is resolved once, at compile time, by
     * {@link OptimizationConfUtil#getThetaSketchK}: the {@code compiler.sketch.theta.k} given in a SET statement if
     * there is one, otherwise the service's setting. It is shipped with the job, so the local and global steps build
     * and merge sketches of the same size.
     */
    public static final IFunctionTypeInferer SET_ARGUMENT_TYPE_AND_THETA_K = (expr, fd, context, compilerProps, mp) -> {
        ILogicalExpression arg = ((AbstractFunctionCallExpression) expr).getArguments().get(0).getValue();
        fd.setImmutableStates(TypeComputeUtils.getActualType((IAType) context.getType(arg)),
                OptimizationConfUtil.getThetaSketchK(compilerProps, mp.getConfig(), expr.getSourceLocation()));
    };

    /**
     * Passes each KLL sketch function its argument type and K, {@code compiler.sketch.kll.k}, as for theta.
     */
    public static final IFunctionTypeInferer SET_ARGUMENT_TYPE_AND_KLL_K = (expr, fd, context, compilerProps, mp) -> {
        ILogicalExpression arg = ((AbstractFunctionCallExpression) expr).getArguments().get(0).getValue();
        fd.setImmutableStates(TypeComputeUtils.getActualType((IAType) context.getType(arg)),
                OptimizationConfUtil.getKllSketchK(compilerProps, mp.getConfig(), expr.getSourceLocation()));
    };

    /**
     * Fails the query at compile time when the percentile of kll-percentile is a constant outside 0 to 1. This runs
     * after constant folding, so it also catches {@code 0 - 0.5}, and a statement parameter, which is translated into
     * a constant. A percentile that is not a constant, such as {@code random() + 2}, is checked when the query runs.
     */
    public static final IFunctionTypeInferer CHECK_CONSTANT_PERCENTILE = (expr, fd, context, compilerProps, mp) -> {
        ILogicalExpression arg = ((AbstractFunctionCallExpression) expr).getArguments().get(1).getValue();
        IAObject value = ConstantExpressionUtil.getConstantIaObject(arg, null);
        if (value == null
                || ATypeHierarchy.getTypeDomain(value.getType().getTypeTag()) != ATypeHierarchy.Domain.NUMERIC) {
            return;
        }
        double q;
        try {
            q = ((ADouble) ATypeHierarchy.convertNumericTypeObject(value, ATypeTag.DOUBLE)).getDoubleValue();
        } catch (HyracksDataException e) {
            throw new CompilationException(ErrorCode.COMPILATION_ERROR, e, expr.getSourceLocation(), e.getMessage());
        }
        if (!KllSketchUtil.isValidPercentile(q)) {
            throw new CompilationException(ErrorCode.VALUE_OUT_OF_RANGE, expr.getSourceLocation(),
                    KllPercentileDescriptor
                            .getReportedFunction(((AbstractFunctionCallExpression) expr).getFunctionIdentifier()),
                    ExceptionUtil.indexToPosition(1), 0, 1, q);
        }
    };
}
