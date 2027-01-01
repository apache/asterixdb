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
package org.apache.asterix.optimizer.rules;

import java.util.Set;

import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.utils.ConstantExpressionUtil;
import org.apache.asterix.runtime.aggregates.std.QuantileExactHelper;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.algebricks.core.rewriter.base.IAlgebraicRewriteRule;

/**
 * Moves the level of an exact-quantile call out of its second argument and into the parameters of the call, so that
 * the call takes the single input that rewrites of aggregates expect: <code>sql-quantile_exact($x, 0.9)</code> becomes
 * <code>sql-quantile_exact($x)</code>.
 * <p>
 * Only a numeric constant is moved. Anything else stays an argument, for
 * {@code FunctionTypeInferers.QuantileExactTypeInferer} to reject with the same error as before; this rule runs
 * after constant folding, so a level that folds to a constant is moved.
 */
public class QuantileExactParameterCheckAndSetRule implements IAlgebraicRewriteRule {

    // GLOBAL_SQL_QUANTILE_EXACT does not exist yet when this rule runs, as aggregates are split later
    private static final Set<FunctionIdentifier> QUANTILE_FUNCTIONS =
            Set.of(BuiltinFunctions.SCALAR_SQL_QUANTILE_EXACT, BuiltinFunctions.SQL_QUANTILE_EXACT);

    @Override
    public boolean rewritePost(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        return opRef.getValue().acceptExpressionTransform(QuantileExactParameterCheckAndSetRule::checkAndSetLevels);
    }

    private static boolean checkAndSetLevels(Mutable<ILogicalExpression> exprRef) {
        ILogicalExpression expr = exprRef.getValue();
        if (expr.getExpressionTag() != LogicalExpressionTag.FUNCTION_CALL) {
            return false;
        }
        AbstractFunctionCallExpression call = (AbstractFunctionCallExpression) expr;
        boolean changed = false;
        for (Mutable<ILogicalExpression> arg : call.getArguments()) {
            changed |= checkAndSetLevels(arg);
        }
        if (!QUANTILE_FUNCTIONS.contains(call.getFunctionIdentifier()) || call.getArguments().size() != 2) {
            return changed;
        }
        IAObject levelObject = ConstantExpressionUtil.getConstantIaObject(call.getArguments().get(1).getValue(), null);
        double level = levelObject == null ? Double.NaN : QuantileExactHelper.getLevel(levelObject);
        if (Double.isNaN(level)) {
            return changed;
        }
        call.setOpaqueParameters(new Object[] { level });
        call.getArguments().remove(1);
        return true;
    }
}
