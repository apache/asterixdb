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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalPlan;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.AggregateFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.VariableReferenceExpression;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractOperatorWithNestedPlans;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AggregateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ClusterByOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ProjectOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SubplanOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.UnnestOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.visitors.VariableUtilities;
import org.apache.hyracks.algebricks.core.algebra.util.OperatorManipulationUtil;
import org.apache.hyracks.algebricks.core.algebra.util.OperatorPropertiesUtil;
import org.apache.hyracks.algebricks.core.algebra.visitors.ILogicalExpressionReferenceTransform;
import org.apache.hyracks.algebricks.core.rewriter.base.IAlgebraicRewriteRule;

public class PushAggregateIntoNestedSubplanRule implements IAlgebraicRewriteRule {

    @Override
    public boolean rewritePre(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        if (context.checkIfInDontApplySet(this, opRef.get())) {
            return false;
        }
        Map<LogicalVariable, Integer> nspAggVars = new HashMap<>();
        Map<LogicalVariable, Integer> nspAggVarToPlanIndex = new HashMap<>();
        Map<LogicalVariable, AbstractOperatorWithNestedPlans> nspWithAgg = new HashMap<>();
        Map<ILogicalExpression, ILogicalExpression> aggExprToVarExpr = new HashMap<>();
        // first collect vars. referring to listified sequences
        boolean changed = collectVarsBottomUp(opRef, context, nspAggVars, nspWithAgg, nspAggVarToPlanIndex,
                aggExprToVarExpr, true);
        if (changed) {
            removeRedundantListifies(nspAggVars, nspWithAgg, nspAggVarToPlanIndex);
        }
        return changed;
    }

    private void removeRedundantListifies(Map<LogicalVariable, Integer> nspAggVars,
            Map<LogicalVariable, AbstractOperatorWithNestedPlans> nspWithAgg,
            Map<LogicalVariable, Integer> nspAggVarToPlanIndex) throws AlgebricksException {
        List<Pair<AbstractOperatorWithNestedPlans, Integer>> removeList = new ArrayList<>();
        for (Map.Entry<LogicalVariable, Integer> aggVarEntry : nspAggVars.entrySet()) {
            LogicalVariable aggVar = aggVarEntry.getKey();
            int occurs = aggVarEntry.getValue();
            if (occurs == 0) {
                AbstractOperatorWithNestedPlans nspOp = nspWithAgg.get(aggVar);
                AggregateOperator aggOp = (AggregateOperator) nspOp.getNestedPlans()
                        .get(nspAggVarToPlanIndex.get(aggVar)).getRoots().get(0).getValue();
                int pos = aggOp.getVariables().indexOf(aggVar);
                if (pos >= 0) {
                    aggOp.getVariables().remove(pos);
                    aggOp.getExpressions().remove(pos);
                    List<LogicalVariable> producedVarsAtAgg = new ArrayList<>();
                    VariableUtilities.getProducedVariablesInDescendantsAndSelf(aggOp, producedVarsAtAgg);
                    if (producedVarsAtAgg.isEmpty()) {
                        removeList.add(Pair.of(nspOp, nspAggVarToPlanIndex.get(aggVar)));
                    }
                }
            }
        }

        // Collects subplans that is to be removed.
        Map<AbstractOperatorWithNestedPlans, List<ILogicalPlan>> nspToSubplanListMap = new HashMap<>();
        for (Pair<AbstractOperatorWithNestedPlans, Integer> remove : removeList) {
            AbstractOperatorWithNestedPlans groupByOperator = remove.getLeft();
            ILogicalPlan subplan = remove.getLeft().getNestedPlans().get(remove.getRight());
            if (nspToSubplanListMap.containsKey(groupByOperator)) {
                List<ILogicalPlan> subplans = nspToSubplanListMap.get(groupByOperator);
                subplans.add(subplan);
            } else {
                List<ILogicalPlan> subplans = new ArrayList<>();
                subplans.add(subplan);
                nspToSubplanListMap.put(groupByOperator, subplans);
            }
        }
        // Removes subplans.
        nspToSubplanListMap.forEach((key, value) -> key.getNestedPlans().removeAll(value));
    }

    private boolean collectVarsBottomUp(Mutable<ILogicalOperator> opRef, IOptimizationContext context,
            Map<LogicalVariable, Integer> nspListifyVarsCount,
            Map<LogicalVariable, AbstractOperatorWithNestedPlans> nspWithAgg,
            Map<LogicalVariable, Integer> nspAggVarToPlanIndex,
            Map<ILogicalExpression, ILogicalExpression> aggregateExprToVarExpr, boolean first)
            throws AlgebricksException {
        AbstractLogicalOperator op1 = (AbstractLogicalOperator) opRef.getValue();
        if (!first) {
            context.addToDontApplySet(this, op1);
        }
        boolean change = false;
        for (Mutable<ILogicalOperator> child : op1.getInputs()) {
            if (collectVarsBottomUp(child, context, nspListifyVarsCount, nspWithAgg, nspAggVarToPlanIndex,
                    aggregateExprToVarExpr, false)) {
                change = true;
            }
        }
        Set<LogicalVariable> used = new HashSet<>();
        VariableUtilities.getUsedVariables(op1, used);
        switch (op1.getOperatorTag()) {
            case ASSIGN:
            case SELECT:
            case WINDOW:
                boolean found = false;
                // Do some pre-filtering: check if the operator uses any nsp vars.
                for (LogicalVariable v : used) {
                    if (nspListifyVarsCount.get(v) != null) {
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    break;
                }

                ILogicalExpressionReferenceTransform exprTransform = exprRef -> {
                    Pair<Boolean, ILogicalExpression> p =
                            extractAggFunctionsFromExpression(exprRef, nspWithAgg, aggregateExprToVarExpr, context);
                    if (p.getLeft()) {
                        exprRef.setValue(p.getRight());
                        return true;
                    } else {
                        return false;
                    }
                };
                if (op1.acceptExpressionTransform(exprTransform)) {
                    change = true;
                }
                used.clear();
                VariableUtilities.getUsedVariables(op1, used);
                // increment the count for the ones which are still used
                countListifyUses(nspListifyVarsCount, used);
                break;
            case SUBPLAN:
                // Try to push the subplan into a group-by operator if possible.
                for (LogicalVariable v : used) {
                    Integer m = nspListifyVarsCount.get(v);
                    if (m != null) {
                        AbstractOperatorWithNestedPlans nspOp = nspWithAgg.get(v);
                        if (pushSubplanAsAggIntoNestedSubplan(opRef, nspOp, v, nspListifyVarsCount, nspWithAgg,
                                nspAggVarToPlanIndex, context)) {
                            change = true;
                        } else {
                            nspListifyVarsCount.put(v, m + 1);
                        }
                    }
                }
                if (!change) {
                    // Collect aggregate variables for pushing aggregates into the subplan (if possible).
                    collectAggregateVars(nspListifyVarsCount, nspWithAgg, nspAggVarToPlanIndex,
                            (AbstractOperatorWithNestedPlans) op1);
                }
                break;
            case GROUP:
                // Collect aggregate variables for pushing aggregates into the nested subplan
                // of the group by operator (if possible).
                collectAggregateVars(nspListifyVarsCount, nspWithAgg, nspAggVarToPlanIndex,
                        (AbstractOperatorWithNestedPlans) op1);
                // A decoration can read a listify produced below (an outer variable carried through the
                // group-by); without counting it the listify is removed as unused.
                countListifyUses(nspListifyVarsCount, used);
                break;
            case CLUSTER_BY:
                // CLUSTER BY carries its members listify as a nested plan, exactly as GROUP BY does;
                // enrolling it here lets an aggregate consuming the members list be pushed into that
                // plan before the operator is expanded, so the list itself is never materialized.
                collectAggregateVars(nspListifyVarsCount, nspWithAgg, nspAggVarToPlanIndex,
                        (AbstractOperatorWithNestedPlans) op1);
                countListifyUses(nspListifyVarsCount, used);
                break;
            default:
                countListifyUses(nspListifyVarsCount, used);
        }
        return change;
    }

    private static void countListifyUses(Map<LogicalVariable, Integer> nspListifyVarsCount, Set<LogicalVariable> used) {
        for (LogicalVariable v : used) {
            Integer m = nspListifyVarsCount.get(v);
            if (m != null) {
                nspListifyVarsCount.put(v, m + 1);
            }
        }
    }

    private void collectAggregateVars(Map<LogicalVariable, Integer> nspListifyVarsCount,
            Map<LogicalVariable, AbstractOperatorWithNestedPlans> nspWithAgg,
            Map<LogicalVariable, Integer> nspAggVarToPlanIndex, AbstractOperatorWithNestedPlans op) {
        List<ILogicalPlan> nPlans = op.getNestedPlans();
        for (int planIdx = 0, planCount = nPlans.size(); planIdx < planCount; planIdx++) {
            ILogicalPlan nestedPlan = nPlans.get(planIdx);
            List<Mutable<ILogicalOperator>> roots = nestedPlan.getRoots();
            if (roots.size() != 1) {
                continue;
            }
            AbstractLogicalOperator rootOp = (AbstractLogicalOperator) roots.get(0).getValue();
            if (rootOp.getOperatorTag() != LogicalOperatorTag.AGGREGATE) {
                continue;
            }
            AggregateOperator agg = (AggregateOperator) rootOp;
            // TODO: for now we only consider aggregate operators with every expression being listify()
            // in the future we should check whether this can be relaxed (i.e. if some expressions are listify())
            boolean everyExprIsListify = agg.getExpressions().stream().map(Mutable::getValue)
                    .allMatch(expr -> expr.getExpressionTag() == LogicalExpressionTag.FUNCTION_CALL
                            && ((AbstractFunctionCallExpression) expr).getFunctionIdentifier()
                                    .equals(BuiltinFunctions.LISTIFY));
            if (everyExprIsListify) {
                for (LogicalVariable v : agg.getVariables()) {
                    nspListifyVarsCount.put(v, 0);
                    nspAggVarToPlanIndex.put(v, planIdx);
                    nspWithAgg.put(v, op);
                }
            }
        }
    }

    /**
     * @return a pair whose first member is a boolean which is true iff
     *         something was changed in the expression tree rooted at expr. The
     *         second member is the result of transforming expr.
     */
    private Pair<Boolean, ILogicalExpression> extractAggFunctionsFromExpression(Mutable<ILogicalExpression> exprRef,
            Map<LogicalVariable, AbstractOperatorWithNestedPlans> nspWithAgg,
            Map<ILogicalExpression, ILogicalExpression> aggregateExprToVarExpr, IOptimizationContext context)
            throws AlgebricksException {
        ILogicalExpression expr = exprRef.getValue();
        switch (expr.getExpressionTag()) {
            case FUNCTION_CALL:
                AbstractFunctionCallExpression fce = (AbstractFunctionCallExpression) expr;
                FunctionIdentifier fi = BuiltinFunctions.getAggregateFunction(fce.getFunctionIdentifier());
                if (fi != null) {
                    ILogicalExpression a1 = fce.getArguments().get(0).getValue();
                    if (a1.getExpressionTag() == LogicalExpressionTag.VARIABLE) {
                        LogicalVariable argVar = ((VariableReferenceExpression) a1).getVariableReference();
                        AbstractOperatorWithNestedPlans nspOp = nspWithAgg.get(argVar);
                        if (nspOp != null) {
                            ILogicalExpression varExpr = aggregateExprToVarExpr.get(expr);
                            if (varExpr == null) {
                                LogicalVariable newVar = context.newVar();
                                AggregateFunctionCallExpression aggFun =
                                        BuiltinFunctions.makeAggregateFunctionExpression(fi, fce.getArguments());
                                aggFun.setOpaqueParameters(fce.getOpaqueParameters());
                                aggFun.setSourceLocation(expr.getSourceLocation());
                                rewriteAggregateInNestedSubplan(argVar, nspOp, aggFun, newVar, context);
                                VariableReferenceExpression newVarExpr = new VariableReferenceExpression(newVar);
                                newVarExpr.setSourceLocation(expr.getSourceLocation());
                                aggregateExprToVarExpr.put(expr, newVarExpr);
                                return Pair.of(Boolean.TRUE, newVarExpr);
                            } else {
                                return Pair.of(Boolean.TRUE, varExpr.cloneExpression());
                            }
                        }
                    }
                }

                boolean change = false;
                for (Mutable<ILogicalExpression> a : fce.getArguments()) {
                    Pair<Boolean, ILogicalExpression> aggArg =
                            extractAggFunctionsFromExpression(a, nspWithAgg, aggregateExprToVarExpr, context);
                    if (aggArg.getLeft()) {
                        a.setValue(aggArg.getRight());
                        change = true;
                    }
                }
                return Pair.of(change, fce);
            case VARIABLE:
            case CONSTANT:
                return Pair.of(Boolean.FALSE, expr);
            default:
                throw new IllegalArgumentException();
        }
    }

    private void rewriteAggregateInNestedSubplan(LogicalVariable oldAggVar, AbstractOperatorWithNestedPlans nspOp,
            AggregateFunctionCallExpression aggFun, LogicalVariable newAggVar, IOptimizationContext context)
            throws AlgebricksException {
        for (int j = 0; j < nspOp.getNestedPlans().size(); j++) {
            AggregateOperator aggOp = (AggregateOperator) nspOp.getNestedPlans().get(j).getRoots().get(0).getValue();
            int n = aggOp.getVariables().size();
            for (int i = 0; i < n; i++) {
                LogicalVariable v = aggOp.getVariables().get(i);
                if (v.equals(oldAggVar)) {
                    AbstractFunctionCallExpression oldAggExpr =
                            (AbstractFunctionCallExpression) aggOp.getExpressions().get(i).getValue();
                    AggregateFunctionCallExpression newAggFun = BuiltinFunctions
                            .makeAggregateFunctionExpression(aggFun.getFunctionIdentifier(), new ArrayList<>());
                    newAggFun.setOpaqueParameters(aggFun.getOpaqueParameters());
                    newAggFun.setSourceLocation(oldAggExpr.getSourceLocation());
                    List<Mutable<ILogicalExpression>> oldAggArgs = oldAggExpr.getArguments();
                    for (Mutable<ILogicalExpression> arg : oldAggArgs) {
                        ILogicalExpression cloned = arg.getValue().cloneExpression();
                        newAggFun.getArguments().add(new MutableObject<>(cloned));
                    }
                    List<Mutable<ILogicalExpression>> aggFunArgs = aggFun.getArguments();
                    for (int k = oldAggArgs.size(), ln = aggFunArgs.size(); k < ln; k++) {
                        ILogicalExpression cloned = aggFunArgs.get(k).getValue().cloneExpression();
                        newAggFun.getArguments().add(new MutableObject<>(cloned));
                    }
                    aggOp.getVariables().add(newAggVar);
                    aggOp.getExpressions().add(new MutableObject<>(newAggFun));
                    context.computeAndSetTypeEnvironmentForOperator(aggOp);
                    break;
                }
            }
        }
    }

    private boolean pushSubplanAsAggIntoNestedSubplan(Mutable<ILogicalOperator> subplanOpRef,
            AbstractOperatorWithNestedPlans nspOp, LogicalVariable varFromNestedAgg,
            Map<LogicalVariable, Integer> nspAggVars, Map<LogicalVariable, AbstractOperatorWithNestedPlans> nspWithAgg,
            Map<LogicalVariable, Integer> nspAggVarToPlanIndex, IOptimizationContext context)
            throws AlgebricksException {
        SubplanOperator subplan = (SubplanOperator) subplanOpRef.getValue();
        // only free var can be varFromNestedAgg -- except CLUSTER BY's centroid, which the operator can
        // decorrelate: the assignment centroid is a pre-group per-row value carrying the same vector, so a
        // centroid reference inside a members subquery is substituted with it and the push proceeds.
        LogicalVariable decorrelatableCentroid = null;
        LogicalVariable assignedCentroid = null;
        if (nspOp.getOperatorTag() == LogicalOperatorTag.CLUSTER_BY) {
            ClusterByOperator cbOp = (ClusterByOperator) nspOp;
            decorrelatableCentroid = cbOp.getCentroidVariable();
            assignedCentroid = cbOp.getAssignedCentroidVariable();
        }
        boolean usesCentroid = false;
        HashSet<LogicalVariable> freeVars = new HashSet<>();
        OperatorPropertiesUtil.getFreeVariablesInSubplans(subplan, freeVars);
        for (LogicalVariable vFree : freeVars) {
            if (vFree.equals(decorrelatableCentroid) && assignedCentroid != null) {
                usesCentroid = true;
            } else if (!vFree.equals(varFromNestedAgg)) {
                return false;
            }
        }

        List<ILogicalPlan> plans = subplan.getNestedPlans();
        if (plans.size() > 1) {
            return false;
        }
        ILogicalPlan p = plans.get(0);
        if (p.getRoots().size() > 1) {
            return false;
        }
        Mutable<ILogicalOperator> opRef = p.getRoots().get(0);
        AbstractLogicalOperator op = (AbstractLogicalOperator) opRef.getValue();
        if (op.getOperatorTag() != LogicalOperatorTag.AGGREGATE) {
            return false;
        }
        AggregateOperator aggInSubplanOp = (AggregateOperator) op;
        LogicalVariable unnestVar = null;
        boolean pushableNestedSubplan = false;
        while (op.getInputs().size() == 1) {
            opRef = op.getInputs().get(0);
            op = (AbstractLogicalOperator) opRef.getValue();
            switch (op.getOperatorTag()) {
                case ASSIGN:
                    break;
                case UNNEST:
                    UnnestOperator unnest = (UnnestOperator) op;
                    if (unnest.getPositionalVariable() != null) {
                        // TODO currently subplan with both accumulating and running aggregate is not supported.
                        return false;
                    }
                    ILogicalExpression expr = unnest.getExpressionRef().getValue();
                    if (expr.getExpressionTag() != LogicalExpressionTag.FUNCTION_CALL) {
                        return false;
                    }
                    AbstractFunctionCallExpression fun = (AbstractFunctionCallExpression) expr;
                    if (fun.getFunctionIdentifier() != BuiltinFunctions.SCAN_COLLECTION) {
                        return false;
                    }
                    ILogicalExpression arg0 = fun.getArguments().get(0).getValue();
                    if (arg0.getExpressionTag() != LogicalExpressionTag.VARIABLE) {
                        return false;
                    }
                    VariableReferenceExpression varExpr = (VariableReferenceExpression) arg0;
                    if (!varExpr.getVariableReference().equals(varFromNestedAgg)) {
                        return false;
                    }
                    opRef = op.getInputs().get(0);
                    op = (AbstractLogicalOperator) opRef.getValue();
                    if (op.getOperatorTag() != LogicalOperatorTag.NESTEDTUPLESOURCE) {
                        return false;
                    }
                    pushableNestedSubplan = true;
                    unnestVar = unnest.getVariable();
                    break;
                default:
                    return false;
            }
        }
        if (!pushableNestedSubplan) {
            return false;
        }
        Set<ILogicalOperator> visited = new HashSet<>();
        for (int i = 0; i < nspOp.getNestedPlans().size(); i++) {
            Mutable<ILogicalOperator> nspAggRef = nspOp.getNestedPlans().get(i).getRoots().get(0);
            AggregateOperator nspAgg = (AggregateOperator) nspAggRef.getValue();
            Mutable<ILogicalOperator> nspAggChildRef = nspAgg.getInputs().get(0);
            LogicalVariable listifyVar = findListifiedVariable(nspAgg, varFromNestedAgg);
            if (listifyVar != null) {
                OperatorManipulationUtil.substituteVarRec(aggInSubplanOp, unnestVar, listifyVar, true, context,
                        visited);
                visited.clear();
                if (usesCentroid) {
                    // Scoped by hand: a recursive utility substitution would follow the nested-tuple-source
                    // back into the CLUSTER BY operator and rewrite its own centroid variable. Walk only the
                    // pushed pipeline, swap references inside expressions, and add the assignment centroid to
                    // any interior projection so the variable actually flows to its new uses.
                    ILogicalOperator walk = aggInSubplanOp;
                    while (walk != null && walk.getOperatorTag() != LogicalOperatorTag.NESTEDTUPLESOURCE) {
                        for (Mutable<ILogicalExpression> exprRef : collectExpressions(walk)) {
                            if (exprRef.getValue().getExpressionTag() == LogicalExpressionTag.VARIABLE
                                    && ((VariableReferenceExpression) exprRef.getValue()).getVariableReference()
                                            .equals(decorrelatableCentroid)) {
                                VariableReferenceExpression sub = new VariableReferenceExpression(assignedCentroid);
                                sub.setSourceLocation(exprRef.getValue().getSourceLocation());
                                exprRef.setValue(sub);
                            } else {
                                exprRef.getValue().substituteVar(decorrelatableCentroid, assignedCentroid);
                            }
                        }
                        if (walk.getOperatorTag() == LogicalOperatorTag.PROJECT
                                && !((ProjectOperator) walk).getVariables().contains(assignedCentroid)) {
                            ((ProjectOperator) walk).getVariables().add(assignedCentroid);
                        }
                        walk = walk.getInputs().isEmpty() ? null : walk.getInputs().get(0).getValue();
                    }
                }
                nspAgg.getVariables().addAll(aggInSubplanOp.getVariables());
                nspAgg.getExpressions().addAll(aggInSubplanOp.getExpressions());
                for (LogicalVariable v : aggInSubplanOp.getVariables()) {
                    nspWithAgg.put(v, nspOp);
                    nspAggVars.put(v, 0);
                    nspAggVarToPlanIndex.put(v, i);
                }

                Mutable<ILogicalOperator> opRef1InSubplan = aggInSubplanOp.getInputs().get(0);
                if (!opRef1InSubplan.getValue().getInputs().isEmpty()) {
                    Mutable<ILogicalOperator> opRef2InSubplan = opRef1InSubplan.getValue().getInputs().get(0);
                    AbstractLogicalOperator op2InSubplan = (AbstractLogicalOperator) opRef2InSubplan.getValue();
                    if (op2InSubplan.getOperatorTag() != LogicalOperatorTag.NESTEDTUPLESOURCE) {
                        List<Mutable<ILogicalOperator>> nspInpList = nspAgg.getInputs();
                        nspInpList.clear();
                        nspInpList.add(opRef1InSubplan);
                        while (true) {
                            opRef2InSubplan = opRef1InSubplan.getValue().getInputs().get(0);
                            op2InSubplan = (AbstractLogicalOperator) opRef2InSubplan.getValue();
                            if (op2InSubplan.getOperatorTag() == LogicalOperatorTag.UNNEST) {
                                List<Mutable<ILogicalOperator>> opInpList = opRef1InSubplan.getValue().getInputs();
                                opInpList.clear();
                                opInpList.add(nspAggChildRef);
                                break;
                            }
                            opRef1InSubplan = opRef2InSubplan;
                            if (opRef1InSubplan.getValue().getInputs().isEmpty()) {
                                throw new IllegalStateException(
                                        "PushAggregateIntoNestedSubplanRule: could not find UNNEST.");
                            }
                        }
                    }
                }
                subplanOpRef.setValue(subplan.getInputs().get(0).getValue());
                OperatorPropertiesUtil.typeOpRec(nspAggRef, context);
                return true;
            }
        }
        return false;

    }

    private static List<Mutable<ILogicalExpression>> collectExpressions(ILogicalOperator op)
            throws AlgebricksException {
        List<Mutable<ILogicalExpression>> refs = new ArrayList<>();
        ((AbstractLogicalOperator) op).acceptExpressionTransform(ref -> {
            refs.add(ref);
            return false;
        });
        return refs;
    }

    private LogicalVariable findListifiedVariable(AggregateOperator nspAgg, LogicalVariable varFromNestedAgg) {
        int n = nspAgg.getVariables().size();
        for (int i = 0; i < n; i++) {
            if (nspAgg.getVariables().get(i).equals(varFromNestedAgg)) {
                AbstractFunctionCallExpression fce =
                        (AbstractFunctionCallExpression) nspAgg.getExpressions().get(i).getValue();
                if (fce.getFunctionIdentifier().equals(BuiltinFunctions.LISTIFY)) {
                    ILogicalExpression argExpr = fce.getArguments().get(0).getValue();
                    if (argExpr.getExpressionTag() == LogicalExpressionTag.VARIABLE) {
                        return ((VariableReferenceExpression) argExpr).getVariableReference();
                    }
                }
            }
        }
        return null;
    }

}
