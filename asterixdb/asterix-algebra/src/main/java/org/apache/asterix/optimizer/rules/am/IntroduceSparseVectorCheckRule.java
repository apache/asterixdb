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
package org.apache.asterix.optimizer.rules.am;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.asterix.om.base.ADouble;
import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.om.constants.AsterixConstantValue;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.hierachy.ATypeHierarchy;
import org.apache.asterix.om.types.hierachy.ATypeHierarchy.Domain;
import org.apache.asterix.optimizer.rules.PushLimitIntoOrderByRule;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.ConstantExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.ScalarFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.VariableReferenceExpression;
import org.apache.hyracks.algebricks.core.algebra.functions.AlgebricksBuiltinFunctions;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator.ExecutionMode;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AssignOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.LimitOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.OrderOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SelectOperator;
import org.apache.hyracks.algebricks.core.algebra.util.OperatorManipulationUtil;
import org.apache.hyracks.algebricks.core.rewriter.base.IAlgebraicRewriteRule;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.SourceLocation;

/**
 * Rewrites a threshold on a sparse vector score into a check that {@link InvertedIndexAccessMethod} can answer:
 * <pre>
 * SELECT sparse-vector-dot-product(v, q) > c
 * </pre>
 * into
 * <pre>
 * SELECT get-item($c, 0)
 *   ASSIGN $c = sparse-vector-dot-product-check(v, q, t)
 * </pre>
 * Multiple thresholds on a score are merged into the strictest, t, which must be positive because the index does not
 * hold zero scores. For {@code ORDER BY score DESC LIMIT k}, k is added to the check as its fourth argument.
 */
public class IntroduceSparseVectorCheckRule implements IAlgebraicRewriteRule {

    @Override
    public boolean rewritePost(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        ILogicalOperator op = opRef.get();
        if (op.getOperatorTag() == LogicalOperatorTag.SELECT) {
            return introduceCheck((SelectOperator) op, context);
        }
        if (op.getOperatorTag() == LogicalOperatorTag.LIMIT) {
            return introduceTopK((LimitOperator) op, context);
        }
        return false;
    }

    private record Bound(Mutable<ILogicalExpression> conjunct, AbstractFunctionCallExpression call,
            AssignOperator assign, int assignExprIdx, double threshold) {
    }

    private static boolean introduceCheck(SelectOperator select, IOptimizationContext context)
            throws AlgebricksException {
        List<AssignOperator> assigns = new ArrayList<>();
        ILogicalOperator child = select.getInputs().getFirst().get();
        while (child.getOperatorTag() == LogicalOperatorTag.SELECT) {
            child = child.getInputs().getFirst().get();
        }
        while (child.getOperatorTag() == LogicalOperatorTag.ASSIGN) {
            assigns.add((AssignOperator) child);
            child = child.getInputs().getFirst().get();
        }
        List<Mutable<ILogicalExpression>> conjuncts = new ArrayList<>();
        flattenConjuncts(select.getCondition(), conjuncts);
        List<Bound> bounds = new ArrayList<>();
        for (Mutable<ILogicalExpression> conjunct : conjuncts) {
            Bound bound = getLowerBound(conjunct, assigns);
            if (bound != null) {
                bounds.add(bound);
            }
        }
        boolean changed = false;
        while (!bounds.isEmpty()) {
            AbstractFunctionCallExpression call = bounds.getFirst().call();
            List<Bound> group = new ArrayList<>();
            List<Bound> others = new ArrayList<>();
            for (Bound bound : bounds) {
                (bound.call().equals(call) ? group : others).add(bound);
            }
            bounds = others;
            Bound strictest = group.getFirst();
            Bound withAssign = null;
            for (Bound bound : group) {
                if (bound.threshold() > strictest.threshold()) {
                    strictest = bound;
                }
                if (withAssign == null && bound.assign() != null) {
                    withAssign = bound;
                }
            }
            int fieldArgIdx = getFieldArgIndex(call);
            if (strictest.threshold() <= 0 || fieldArgIdx < 0) {
                continue;
            }
            LogicalVariable checkVar = introduceCheckAssign(select, call, fieldArgIdx, strictest.threshold(),
                    withAssign != null ? withAssign.assign() : null, context);
            if (withAssign != null) {
                withAssign.assign().getExpressions().get(withAssign.assignExprIdx())
                        .setValue(makeGetItem(checkVar, 1, call.getSourceLocation()));
                context.computeAndSetTypeEnvironmentForOperator(withAssign.assign());
            }
            group.getFirst().conjunct().setValue(makeGetItem(checkVar, 0, call.getSourceLocation()));
            for (int i = 1; i < group.size(); i++) {
                Mutable<ILogicalExpression> implied = group.get(i).conjunct();
                conjuncts.removeIf(conjunct -> conjunct == implied);
            }
            changed = true;
        }
        if (!changed) {
            return false;
        }
        if (conjuncts.size() == 1) {
            select.getCondition().setValue(conjuncts.getFirst().get());
        } else {
            ScalarFunctionCallExpression and = new ScalarFunctionCallExpression(
                    BuiltinFunctions.getBuiltinFunctionInfo(AlgebricksBuiltinFunctions.AND), conjuncts);
            and.setSourceLocation(select.getCondition().get().getSourceLocation());
            select.getCondition().setValue(and);
        }
        context.computeAndSetTypeEnvironmentForOperator(select);
        return true;
    }

    /** The access method requires the stored vector to be assigned to a variable. */
    private static LogicalVariable introduceCheckAssign(SelectOperator select, AbstractFunctionCallExpression call,
            int fieldArgIdx, double threshold, AssignOperator scoreAssign, IOptimizationContext context)
            throws AlgebricksException {
        SourceLocation sourceLoc = call.getSourceLocation();
        List<Mutable<ILogicalExpression>> checkArgs = OperatorManipulationUtil.cloneExpressions(call.getArguments());
        Mutable<ILogicalOperator> inputRef =
                scoreAssign != null ? scoreAssign.getInputs().getFirst() : select.getInputs().getFirst();
        ILogicalOperator input = inputRef.get();
        // The access method only considers partitioned operators.
        ExecutionMode executionMode = input.getExecutionMode();
        Mutable<ILogicalExpression> fieldArg = checkArgs.get(fieldArgIdx);
        if (fieldArg.get().getExpressionTag() != LogicalExpressionTag.VARIABLE) {
            LogicalVariable fieldVar = context.newVar();
            AssignOperator fieldAssign = new AssignOperator(fieldVar, new MutableObject<>(fieldArg.get()));
            fieldAssign.setSourceLocation(sourceLoc);
            fieldAssign.setExecutionMode(executionMode);
            fieldAssign.getInputs().add(new MutableObject<>(input));
            context.computeAndSetTypeEnvironmentForOperator(fieldAssign);
            VariableReferenceExpression fieldVarRef = new VariableReferenceExpression(fieldVar);
            fieldVarRef.setSourceLocation(sourceLoc);
            fieldArg.setValue(fieldVarRef);
            input = fieldAssign;
        }
        checkArgs.add(new MutableObject<>(new ConstantExpression(new AsterixConstantValue(new ADouble(threshold)))));
        ScalarFunctionCallExpression check = new ScalarFunctionCallExpression(
                BuiltinFunctions.getBuiltinFunctionInfo(BuiltinFunctions.SPARSE_VECTOR_DOT_PRODUCT_CHECK), checkArgs);
        check.setSourceLocation(sourceLoc);
        LogicalVariable checkVar = context.newVar();
        AssignOperator checkAssign = new AssignOperator(checkVar, new MutableObject<>(check));
        checkAssign.setSourceLocation(sourceLoc);
        checkAssign.setExecutionMode(executionMode);
        checkAssign.getInputs().add(new MutableObject<>(input));
        inputRef.setValue(checkAssign);
        context.computeAndSetTypeEnvironmentForOperator(checkAssign);
        return checkVar;
    }

    private static void flattenConjuncts(Mutable<ILogicalExpression> exprRef, List<Mutable<ILogicalExpression>> out) {
        ILogicalExpression expr = exprRef.get();
        if (expr.getExpressionTag() == LogicalExpressionTag.FUNCTION_CALL && ((AbstractFunctionCallExpression) expr)
                .getFunctionIdentifier().equals(AlgebricksBuiltinFunctions.AND)) {
            for (Mutable<ILogicalExpression> arg : ((AbstractFunctionCallExpression) expr).getArguments()) {
                flattenConjuncts(arg, out);
            }
        } else {
            out.add(exprRef);
        }
    }

    private static Bound getLowerBound(Mutable<ILogicalExpression> conjunct, List<AssignOperator> assigns)
            throws AlgebricksException {
        if (conjunct.get().getExpressionTag() != LogicalExpressionTag.FUNCTION_CALL) {
            return null;
        }
        AbstractFunctionCallExpression cmp = (AbstractFunctionCallExpression) conjunct.get();
        FunctionIdentifier fid = cmp.getFunctionIdentifier();
        if (cmp.getArguments().size() != 2) {
            return null;
        }
        ILogicalExpression lhs = cmp.getArguments().get(0).get();
        ILogicalExpression rhs = cmp.getArguments().get(1).get();
        boolean strict;
        ILogicalExpression score;
        ILogicalExpression bound;
        if ((fid.equals(AlgebricksBuiltinFunctions.GT) || fid.equals(AlgebricksBuiltinFunctions.GE))
                && rhs.getExpressionTag() == LogicalExpressionTag.CONSTANT) {
            strict = fid.equals(AlgebricksBuiltinFunctions.GT);
            score = lhs;
            bound = rhs;
        } else if ((fid.equals(AlgebricksBuiltinFunctions.LT) || fid.equals(AlgebricksBuiltinFunctions.LE))
                && lhs.getExpressionTag() == LogicalExpressionTag.CONSTANT) {
            strict = fid.equals(AlgebricksBuiltinFunctions.LT);
            score = rhs;
            bound = lhs;
        } else {
            return null;
        }
        Double threshold = getNumericValue((ConstantExpression) bound);
        // score > c is the same as score >= nextUp(c), except for INF.
        if (threshold == null || threshold.isNaN() || (strict && threshold == Double.POSITIVE_INFINITY)) {
            return null;
        }
        double minScore = strict ? Math.nextUp(threshold) : threshold;
        if (isSparseVectorScore(score)) {
            return new Bound(conjunct, (AbstractFunctionCallExpression) score, null, -1, minScore);
        }
        if (score.getExpressionTag() != LogicalExpressionTag.VARIABLE) {
            return null;
        }
        LogicalVariable scoreVar = ((VariableReferenceExpression) score).getVariableReference();
        for (AssignOperator assign : assigns) {
            int idx = assign.getVariables().indexOf(scoreVar);
            if (idx >= 0) {
                ILogicalExpression expr = assign.getExpressions().get(idx).get();
                return isSparseVectorScore(expr)
                        ? new Bound(conjunct, (AbstractFunctionCallExpression) expr, assign, idx, minScore) : null;
            }
        }
        return null;
    }

    private static boolean isSparseVectorScore(ILogicalExpression expr) {
        return expr.getExpressionTag() == LogicalExpressionTag.FUNCTION_CALL && ((AbstractFunctionCallExpression) expr)
                .getFunctionIdentifier().equals(BuiltinFunctions.SPARSE_VECTOR_DOT_PRODUCT);
    }

    private static Double getNumericValue(ConstantExpression constant) throws AlgebricksException {
        if (!(constant.getValue() instanceof AsterixConstantValue value)) {
            return null;
        }
        IAObject object = value.getObject();
        if (ATypeHierarchy.getTypeDomain(object.getType().getTypeTag()) != Domain.NUMERIC) {
            return null;
        }
        try {
            return ((ADouble) ATypeHierarchy.convertNumericTypeObject(object, ATypeTag.DOUBLE)).getDoubleValue();
        } catch (HyracksDataException e) {
            throw new AlgebricksException(e);
        }
    }

    private static int getFieldArgIndex(AbstractFunctionCallExpression call) {
        Set<LogicalVariable> arg0Vars = new HashSet<>();
        Set<LogicalVariable> arg1Vars = new HashSet<>();
        call.getArguments().get(0).get().getUsedVariables(arg0Vars);
        call.getArguments().get(1).get().getUsedVariables(arg1Vars);
        if (arg0Vars.isEmpty() == arg1Vars.isEmpty()) {
            return -1;
        }
        return arg0Vars.isEmpty() ? 1 : 0;
    }

    private static boolean introduceTopK(LimitOperator limit, IOptimizationContext context) throws AlgebricksException {
        Integer topK = PushLimitIntoOrderByRule.getOutputLimit(limit);
        if (topK == null || topK <= 0) {
            return false;
        }
        ILogicalOperator op = limit.getInputs().getFirst().get();
        while (op.getOperatorTag() == LogicalOperatorTag.ASSIGN) {
            op = op.getInputs().getFirst().get();
        }
        if (op.getOperatorTag() != LogicalOperatorTag.ORDER) {
            return false;
        }
        OrderOperator order = (OrderOperator) op;
        if (order.getOrderExpressions().size() != 1
                || order.getOrderExpressions().getFirst().getLeft().getKind() != OrderOperator.IOrder.OrderKind.DESC
                || order.getOrderExpressions().getFirst().getRight().get()
                        .getExpressionTag() != LogicalExpressionTag.VARIABLE) {
            return false;
        }
        LogicalVariable scoreVar =
                ((VariableReferenceExpression) order.getOrderExpressions().getFirst().getRight().get())
                        .getVariableReference();

        List<SelectOperator> selects = new ArrayList<>();
        LogicalVariable checkVar = null;
        AbstractFunctionCallExpression scoreCall = null;
        AbstractFunctionCallExpression check = null;
        AssignOperator checkAssign = null;
        op = order.getInputs().getFirst().get();
        while (check == null) {
            if (op.getOperatorTag() == LogicalOperatorTag.SELECT) {
                selects.add((SelectOperator) op);
            } else if (op.getOperatorTag() == LogicalOperatorTag.ASSIGN) {
                AssignOperator assign = (AssignOperator) op;
                for (int i = 0; i < assign.getVariables().size(); i++) {
                    LogicalVariable var = assign.getVariables().get(i);
                    ILogicalExpression expr = assign.getExpressions().get(i).get();
                    if (var.equals(scoreVar)) {
                        checkVar = getItemSource(expr, 1);
                        if (checkVar == null) {
                            if (!isSparseVectorScore(expr)) {
                                return false;
                            }
                            scoreCall = (AbstractFunctionCallExpression) expr;
                        }
                    } else if (checkVar != null ? var.equals(checkVar) : isCheckOf(expr, scoreCall)) {
                        if (!isSparseVectorCheck(expr)) {
                            return false;
                        }
                        checkVar = var;
                        check = (AbstractFunctionCallExpression) expr;
                        checkAssign = assign;
                    }
                }
            } else {
                return false;
            }
            op = op.getInputs().getFirst().get();
        }
        for (SelectOperator select : selects) {
            if (!checkVar.equals(getItemSource(select.getCondition().get(), 0))) {
                return false;
            }
        }
        if (check.getArguments().size() != 3 || !hasOnlyAssignsAboveScan(op)) {
            return false;
        }
        check.getArguments().add(new MutableObject<>(AccessMethodUtils.createInt32Constant(topK)));
        context.computeAndSetTypeEnvironmentForOperator(checkAssign);
        return true;
    }

    private static boolean isSparseVectorCheck(ILogicalExpression expr) {
        return expr.getExpressionTag() == LogicalExpressionTag.FUNCTION_CALL && ((AbstractFunctionCallExpression) expr)
                .getFunctionIdentifier().equals(BuiltinFunctions.SPARSE_VECTOR_DOT_PRODUCT_CHECK);
    }

    private static boolean isCheckOf(ILogicalExpression expr, AbstractFunctionCallExpression score) {
        if (score == null || !isSparseVectorCheck(expr)) {
            return false;
        }
        List<Mutable<ILogicalExpression>> checkArgs = ((AbstractFunctionCallExpression) expr).getArguments();
        List<Mutable<ILogicalExpression>> scoreArgs = score.getArguments();
        return checkArgs.get(0).get().equals(scoreArgs.get(0).get())
                && checkArgs.get(1).get().equals(scoreArgs.get(1).get());
    }

    private static LogicalVariable getItemSource(ILogicalExpression expr, int idx) {
        if (expr.getExpressionTag() != LogicalExpressionTag.FUNCTION_CALL) {
            return null;
        }
        AbstractFunctionCallExpression getItem = (AbstractFunctionCallExpression) expr;
        if (!getItem.getFunctionIdentifier().equals(BuiltinFunctions.GET_ITEM)) {
            return null;
        }
        ILogicalExpression list = getItem.getArguments().get(0).get();
        ILogicalExpression index = getItem.getArguments().get(1).get();
        if (list.getExpressionTag() != LogicalExpressionTag.VARIABLE
                || index.getExpressionTag() != LogicalExpressionTag.CONSTANT
                || !AccessMethodUtils.createInt32Constant(idx).equals(index)) {
            return null;
        }
        return ((VariableReferenceExpression) list).getVariableReference();
    }

    private static ScalarFunctionCallExpression makeGetItem(LogicalVariable var, int idx, SourceLocation sourceLoc) {
        VariableReferenceExpression varRef = new VariableReferenceExpression(var);
        varRef.setSourceLocation(sourceLoc);
        List<Mutable<ILogicalExpression>> args = new ArrayList<>(2);
        args.add(new MutableObject<>(varRef));
        args.add(new MutableObject<>(AccessMethodUtils.createInt32Constant(idx)));
        ScalarFunctionCallExpression getItem = new ScalarFunctionCallExpression(
                BuiltinFunctions.getBuiltinFunctionInfo(BuiltinFunctions.GET_ITEM), args);
        getItem.setSourceLocation(sourceLoc);
        return getItem;
    }

    private static boolean hasOnlyAssignsAboveScan(ILogicalOperator op) {
        while (op.getOperatorTag() == LogicalOperatorTag.ASSIGN) {
            op = op.getInputs().getFirst().get();
        }
        return op.getOperatorTag() == LogicalOperatorTag.DATASOURCESCAN;
    }
}
