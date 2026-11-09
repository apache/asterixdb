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
import org.apache.asterix.om.functions.IFunctionTypeInferer;
import org.apache.asterix.om.typecomputer.impl.TypeComputeUtils;
import org.apache.asterix.om.types.IAType;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;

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
}
