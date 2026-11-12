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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalPlan;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.VariableReferenceExpression;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractOperatorWithNestedPlans;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AggregateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AssignOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.visitors.VariableUtilities;
import org.apache.hyracks.algebricks.core.algebra.util.OperatorManipulationUtil;
import org.apache.hyracks.algebricks.core.rewriter.base.IAlgebraicRewriteRule;

/**
 * If an aggregate operator builds the same sketch more than once, for example when
 * {@code approx_count_distinct_theta(x)} is used both in SELECT and in HAVING, or {@code approx_percentile(x, 0.5)}
 * and {@code approx_percentile(x, 0.9)} are both asked for, then builds it once and assigns the other variables from
 * it:
 *
 * <pre>
 * group by ... {
 *   aggregate [$x, $y] <- [agg-sql-theta-sketch($v), agg-sql-theta-sketch($v)]
 * }
 * -->
 * assign [$y] <- [$x]
 * group by ... {
 *   aggregate [$x] <- [agg-sql-theta-sketch($v)]
 * }
 * </pre>
 *
 * This is not only a saving. A KLL sketch of more than K values is randomized, so two sketches built from the same
 * values can give different percentiles, and {@code approx_percentile(x, 0.5)} in SELECT could then disagree with the
 * same call in HAVING; one shared sketch makes every read of it consistent. It also avoids doing the work twice:
 * building, sending between the local and global steps, and holding the sketch in memory. Other aggregate functions
 * are left as they are.
 * <p>
 * It applies to the aggregate at the root of a nested plan of an operator, e.g. a group by, window or subplan (the
 * assign is added above that operator), and to an aggregate operator that is the input of another operator (the
 * assign is added right above the aggregate).
 * <p>
 * Like {@code ReuseWindowAggregateRule}, this rule must be followed by {@code RemoveRedundantVariablesRule}, which
 * replaces {@code $y} with {@code $x}, and {@code RemoveUnusedAssignAndAggregateRule}, which removes the new assign.
 * It should run before the rules that split an aggregate into local and global steps, so that the local step builds
 * the sketch once too.
 */
public class ReuseSketchAggregateRule implements IAlgebraicRewriteRule {

    @Override
    public boolean rewritePost(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        AbstractLogicalOperator op = (AbstractLogicalOperator) opRef.getValue();
        boolean changed = false;

        // an aggregate operator that is the input of this operator
        for (Mutable<ILogicalOperator> inputRef : op.getInputs()) {
            ILogicalOperator input = inputRef.getValue();
            if (input.getOperatorTag() != LogicalOperatorTag.AGGREGATE) {
                continue;
            }
            List<LogicalVariable> assignVars = new ArrayList<>();
            List<Mutable<ILogicalExpression>> assignExprs = new ArrayList<>();
            if (removeRepeatedSketches((AggregateOperator) input, Collections.emptySet(), assignVars, assignExprs)) {
                inputRef.setValue(createAssign(assignVars, assignExprs, input, context));
                changed = true;
            }
        }

        // the aggregate at the root of a nested plan of this operator: its variables are this operator's output
        List<LogicalVariable> assignVars = new ArrayList<>();
        List<Mutable<ILogicalExpression>> assignExprs = new ArrayList<>();
        if (op.hasNestedPlans()) {
            // a variable this operator itself uses must stay where it is, since the assign is added above it
            Set<LogicalVariable> usedByOp = new HashSet<>();
            VariableUtilities.getUsedVariables(op, usedByOp);
            for (ILogicalPlan plan : ((AbstractOperatorWithNestedPlans) op).getNestedPlans()) {
                for (Mutable<ILogicalOperator> rootRef : plan.getRoots()) {
                    ILogicalOperator root = rootRef.getValue();
                    if (root.getOperatorTag() == LogicalOperatorTag.AGGREGATE) {
                        removeRepeatedSketches((AggregateOperator) root, usedByOp, assignVars, assignExprs);
                    }
                }
            }
        }

        if (!assignVars.isEmpty()) {
            opRef.setValue(createAssign(assignVars, assignExprs, op, context));
            changed = true;
        }
        return changed;
    }

    /**
     * Removes each sketch call that repeats an earlier one in the same aggregate operator, unless its variable is in
     * {@code keep}, and adds the removed variable and a reference to the earlier variable to {@code assignVars} and
     * {@code assignExprs}.
     */
    private static boolean removeRepeatedSketches(AggregateOperator aggOp, Set<LogicalVariable> keep,
            List<LogicalVariable> assignVars, List<Mutable<ILogicalExpression>> assignExprs) {
        List<LogicalVariable> vars = aggOp.getVariables();
        List<Mutable<ILogicalExpression>> exprs = aggOp.getExpressions();
        boolean changed = false;
        int i = 1;
        while (i < exprs.size()) {
            ILogicalExpression expr = exprs.get(i).getValue();
            VariableReferenceExpression earlierVarRef = isSketch(expr) && !keep.contains(vars.get(i))
                    ? OperatorManipulationUtil.findAssignedVariable(vars.subList(0, i), exprs.subList(0, i), expr)
                    : null;
            if (earlierVarRef == null) {
                i++;
                continue;
            }
            assignVars.add(vars.remove(i));
            exprs.remove(i);
            assignExprs.add(new MutableObject<>(earlierVarRef));
            changed = true;
        }
        return changed;
    }

    private static boolean isSketch(ILogicalExpression expr) {
        return expr.getExpressionTag() == LogicalExpressionTag.FUNCTION_CALL
                && BuiltinFunctions
                        .isSketchAggregateFunction(((AbstractFunctionCallExpression) expr).getFunctionIdentifier())
                && expr.isFunctional();
    }

    private static AssignOperator createAssign(List<LogicalVariable> vars, List<Mutable<ILogicalExpression>> exprs,
            ILogicalOperator input, IOptimizationContext context) throws AlgebricksException {
        AssignOperator assignOp = new AssignOperator(vars, exprs);
        assignOp.getInputs().add(new MutableObject<>(input));
        assignOp.setSourceLocation(input.getSourceLocation());
        context.computeAndSetTypeEnvironmentForOperator(assignOp);
        return assignOp;
    }
}
