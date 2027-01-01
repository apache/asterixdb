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
package org.apache.hyracks.algebricks.rewriter.rules;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.common.utils.ListSet;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.base.PhysicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractReplicateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AssignOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ExchangeOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ProjectOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ReplicateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.UnionAllOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.visitors.IsomorphismUtilities;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.visitors.VariableUtilities;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.AssignPOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.OneToOneExchangePOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.ReplicatePOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.StreamProjectPOperator;
import org.apache.hyracks.algebricks.core.algebra.util.OperatorManipulationUtil;
import org.apache.hyracks.algebricks.core.rewriter.base.IAlgebraicRewriteRule;
import org.apache.hyracks.api.exceptions.SourceLocation;

/**
 * Pre-conditions:
 *      FixReplicateOperatorOutputsRule should be fired
 */
public class ExtractCommonOperatorsRule implements IAlgebraicRewriteRule {

    private final HashMap<Mutable<ILogicalOperator>, List<Mutable<ILogicalOperator>>> childrenToParents =
            new HashMap<>();
    private final List<Mutable<ILogicalOperator>> roots = new ArrayList<>();
    private final List<List<Mutable<ILogicalOperator>>> equivalenceClasses = new ArrayList<>();
    private final HashMap<Mutable<ILogicalOperator>, BitSet> opToCandidateInputs = new HashMap<>();
    private final HashMap<Mutable<ILogicalOperator>, MutableInt> clusterMap = new HashMap<>();
    private final HashMap<Integer, BitSet> clusterWaitForMap = new HashMap<>();
    private int lastUsedClusterId = 0;
    private final Map<Mutable<ILogicalOperator>, BitSet> replicateToOutputs = new HashMap<>();
    private final List<Pair<Mutable<ILogicalOperator>, Boolean>> newOutputs = new ArrayList<>();

    @Override
    public boolean rewritePre(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        AbstractLogicalOperator op = (AbstractLogicalOperator) opRef.getValue();
        if (op.getOperatorTag() != LogicalOperatorTag.WRITE && op.getOperatorTag() != LogicalOperatorTag.WRITE_RESULT
                && op.getOperatorTag() != LogicalOperatorTag.DISTRIBUTE_RESULT) {
            return false;
        }
        MutableObject<ILogicalOperator> mutableOp = new MutableObject<>(op);
        if (!roots.contains(mutableOp)) {
            roots.add(mutableOp);
        }
        return false;
    }

    @Override
    public boolean rewritePost(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        AbstractLogicalOperator op = (AbstractLogicalOperator) opRef.getValue();
        if (op.getOperatorTag() != LogicalOperatorTag.WRITE && op.getOperatorTag() != LogicalOperatorTag.WRITE_RESULT
                && op.getOperatorTag() != LogicalOperatorTag.DISTRIBUTE_RESULT) {
            return false;
        }
        boolean rewritten = false;
        boolean changed;
        if (!roots.isEmpty()) {
            do {
                changed = false;
                // applying the rewriting until fixpoint
                topDownMaterialization(roots);
                genCandidates();
                removeTrivialShare();
                if (!equivalenceClasses.isEmpty()) {
                    changed = rewrite(context);
                }
                if (!rewritten) {
                    rewritten = changed;
                }
                equivalenceClasses.clear();
                childrenToParents.clear();
                opToCandidateInputs.clear();
                resetPlanClusterState();
            } while (changed);
            roots.clear();
        }
        return rewritten;
    }

    private void removeTrivialShare() {
        for (List<Mutable<ILogicalOperator>> candidates : equivalenceClasses) {
            for (int i = candidates.size() - 1; i >= 0; i--) {
                Mutable<ILogicalOperator> opRef = candidates.get(i);
                AbstractLogicalOperator aop = (AbstractLogicalOperator) opRef.getValue();
                if (aop.getOperatorTag() == LogicalOperatorTag.EXCHANGE) {
                    aop = (AbstractLogicalOperator) aop.getInputs().get(0).getValue();
                }
                if (aop.getOperatorTag() == LogicalOperatorTag.EMPTYTUPLESOURCE) {
                    candidates.remove(i);
                }
            }
        }
        for (int i = equivalenceClasses.size() - 1; i >= 0; i--) {
            if (equivalenceClasses.get(i).size() < 2) {
                equivalenceClasses.remove(i);
            }
        }
    }

    private boolean rewrite(IOptimizationContext context) throws AlgebricksException {
        boolean changed = false;
        for (List<Mutable<ILogicalOperator>> members : equivalenceClasses) {
            if (rewriteForOneEquivalentClass(members, context)) {
                changed = true;
            }
        }
        return changed;
    }

    // Check for a special case (ASTERIXDB-3415) to avoid adding Replicate Operator
    // that causes hang during execution of the plan.
    private boolean isUnionAllSink(List<Mutable<ILogicalOperator>> group) {
        if (group.size() != 2) {
            for (int i = 0; i < group.size(); i++) {
                for (int j = i + 1; j < group.size(); j++) {
                    if (isUnionAllSink(List.of(group.get(i), group.get(j)))) {
                        return true;
                    }
                }
            }
            return false;
        }
        List<MutablePair<Mutable<ILogicalOperator>, Integer>> operators = new ArrayList<>();
        if (childrenToParents.containsKey(group.get(0))) {
            for (Mutable<ILogicalOperator> op : childrenToParents.get(group.get(0))) {
                operators.add(new MutablePair<>(op, 0));
            }
        } else {
            return false;
        }
        List<MutablePair<Mutable<ILogicalOperator>, Integer>> unionAllOps = new ArrayList<>();
        while (operators.size() > 0) {
            MutablePair<Mutable<ILogicalOperator>, Integer> entry = operators.remove(0);
            if (entry.getLeft().getValue() instanceof UnionAllOperator) {
                unionAllOps.add(entry);
            } else if (isBlockingExchange(entry.getLeft().getValue())) {
                entry.setRight(1);
            }
            if (childrenToParents.containsKey(entry.getLeft())) {
                for (Mutable<ILogicalOperator> op : childrenToParents.get(entry.getLeft())) {
                    operators.add(new MutablePair<>(op, entry.getRight()));
                }
            }
        }
        if (childrenToParents.containsKey(group.get(1))) {
            for (Mutable<ILogicalOperator> op : childrenToParents.get(group.get(1))) {
                operators.add(new MutablePair<>(op, 0));
            }
        } else {
            return false;
        }
        while (operators.size() > 0) {
            MutablePair<Mutable<ILogicalOperator>, Integer> entry = operators.remove(0);
            if (entry.getLeft().getValue() instanceof UnionAllOperator) {
                for (MutablePair<Mutable<ILogicalOperator>, Integer> unionAllOp : unionAllOps) {
                    if (unionAllOp.getLeft().equals(entry.getLeft()) && unionAllOp.getRight() + entry.getRight() == 1) {
                        return true;
                    }
                }
            } else if (isBlockingExchange(entry.getLeft().getValue())) {
                entry.setRight(1);
            }
            if (childrenToParents.containsKey(entry.getLeft())) {
                for (Mutable<ILogicalOperator> op : childrenToParents.get(entry.getLeft())) {
                    operators.add(new MutablePair<>(op, entry.getRight()));
                }
            }
        }
        return false;
    }

    private static boolean isBlockingExchange(ILogicalOperator op) {
        if (!(op instanceof ExchangeOperator)) {
            return false;
        }
        PhysicalOperatorTag exchangeTag = ((ExchangeOperator) op).getPhysicalOperator().getOperatorTag();
        // a merge above a local aggregate only carries one tuple per partition, so it cannot fill up and block
        return exchangeTag == PhysicalOperatorTag.HASH_PARTITION_EXCHANGE
                || (exchangeTag == PhysicalOperatorTag.RANDOM_MERGE_EXCHANGE
                        && op.getInputs().get(0).getValue().getOperatorTag() != LogicalOperatorTag.AGGREGATE);
    }

    private boolean rewriteForOneEquivalentClass(List<Mutable<ILogicalOperator>> members, IOptimizationContext context)
            throws AlgebricksException {
        List<Mutable<ILogicalOperator>> group = new ArrayList<>();
        boolean rewritten = false;
        while (members.size() > 0) {
            group.clear();
            Mutable<ILogicalOperator> candidate = members.remove(members.size() - 1);
            group.add(candidate);
            for (int i = members.size() - 1; i >= 0; i--) {
                Mutable<ILogicalOperator> peer = members.get(i);
                if (IsomorphismUtilities.isOperatorIsomorphic(candidate.getValue(), peer.getValue())) {
                    group.add(peer);
                    members.remove(i);
                }
            }
            boolean[] materializationFlags = computeMaterilizationFlags(group);
            if (group.isEmpty() || isUnionAllSink(group)) {
                continue;
            }
            candidate = group.get(0);
            SourceLocation candidateSourceLoc = candidate.getValue().getSourceLocation();
            ReplicateOperator rop = new ReplicateOperator(group.size(), materializationFlags);
            rop.setSourceLocation(candidateSourceLoc);
            rop.setPhysicalOperator(new ReplicatePOperator());
            AbstractLogicalOperator aopCandidate = (AbstractLogicalOperator) candidate.getValue();
            List<Mutable<ILogicalOperator>> originalCandidateParents = childrenToParents.get(candidate);

            rop.setExecutionMode(candidate.getValue().getExecutionMode());
            if (aopCandidate.getOperatorTag() == LogicalOperatorTag.EXCHANGE) {
                rop.getInputs().add(candidate);
            } else {
                AbstractLogicalOperator beforeExchange = new ExchangeOperator();
                beforeExchange.setPhysicalOperator(new OneToOneExchangePOperator());
                beforeExchange.setExecutionMode(rop.getExecutionMode());
                Mutable<ILogicalOperator> beforeExchangeRef = new MutableObject<>(beforeExchange);
                beforeExchange.getInputs().add(candidate);
                context.computeAndSetTypeEnvironmentForOperator(beforeExchange);
                beforeExchange.recomputeSchema();
                rop.getInputs().add(beforeExchangeRef);
            }
            context.computeAndSetTypeEnvironmentForOperator(rop);
            rop.recomputeSchema();

            for (Mutable<ILogicalOperator> parentRef : originalCandidateParents) {
                AbstractLogicalOperator parent = (AbstractLogicalOperator) parentRef.getValue();
                int index = parent.getInputs().indexOf(candidate);
                if (parent.getOperatorTag() == LogicalOperatorTag.EXCHANGE) {
                    parent.getInputs().set(index, new MutableObject<>(rop));
                    rop.getOutputs().add(parentRef);
                } else {
                    AbstractLogicalOperator exchange = new ExchangeOperator();
                    exchange.setPhysicalOperator(new OneToOneExchangePOperator());
                    exchange.setExecutionMode(rop.getExecutionMode());
                    MutableObject<ILogicalOperator> exchangeRef = new MutableObject<>(exchange);
                    exchange.getInputs().add(new MutableObject<>(rop));
                    rop.getOutputs().add(exchangeRef);
                    context.computeAndSetTypeEnvironmentForOperator(exchange);
                    exchange.recomputeSchema();
                    parent.getInputs().set(index, exchangeRef);
                    context.computeAndSetTypeEnvironmentForOperator(parent);
                    parent.recomputeSchema();
                }
            }
            List<LogicalVariable> liveVarsNew = new ArrayList<>();
            VariableUtilities.getLiveVariables(candidate.getValue(), liveVarsNew);
            for (Mutable<ILogicalOperator> ref : group) {
                if (ref.equals(candidate)) {
                    continue;
                }
                ListSet<LogicalVariable> liveVarsNewSet = new ListSet<>(liveVarsNew);
                List<LogicalVariable> liveVars = new ArrayList<>(liveVarsNew.size());
                ListSet<LogicalVariable> liveVarsSet = new ListSet<>();
                Map<LogicalVariable, LogicalVariable> variableMappingBack = new HashMap<>();
                IsomorphismUtilities.mapVariablesTopDown(ref.getValue(), candidate.getValue(), variableMappingBack);
                for (LogicalVariable liveVarNew : liveVarsNew) {
                    liveVars.add(variableMappingBack.get(liveVarNew));
                }
                for (LogicalVariable liveVarNew : liveVarsNewSet) {
                    liveVarsSet.add(variableMappingBack.get(liveVarNew));
                }

                SourceLocation refSourceLoc = ref.getValue().getSourceLocation();

                List<Mutable<ILogicalExpression>> assignExprs =
                        OperatorManipulationUtil.createVariableReferences(liveVarsNewSet, candidateSourceLoc);
                AbstractLogicalOperator assignOperator = new AssignOperator(new ArrayList<>(liveVarsSet), assignExprs);
                assignOperator.setSourceLocation(refSourceLoc);
                assignOperator.setExecutionMode(rop.getExecutionMode());
                assignOperator.setPhysicalOperator(new AssignPOperator());
                AbstractLogicalOperator projectOperator = new ProjectOperator(liveVars);
                projectOperator.setSourceLocation(refSourceLoc);
                projectOperator.setPhysicalOperator(new StreamProjectPOperator());
                projectOperator.setExecutionMode(rop.getExecutionMode());
                AbstractLogicalOperator exchOp = new ExchangeOperator();
                exchOp.setPhysicalOperator(new OneToOneExchangePOperator());
                exchOp.setExecutionMode(rop.getExecutionMode());
                exchOp.getInputs().add(new MutableObject<>(rop));
                MutableObject<ILogicalOperator> exchOpRef = new MutableObject<>(exchOp);
                rop.getOutputs().add(exchOpRef);
                assignOperator.getInputs().add(exchOpRef);
                projectOperator.getInputs().add(new MutableObject<>(assignOperator));

                // set the types
                context.computeAndSetTypeEnvironmentForOperator(exchOp);
                exchOp.recomputeSchema();
                context.computeAndSetTypeEnvironmentForOperator(assignOperator);
                assignOperator.recomputeSchema();
                context.computeAndSetTypeEnvironmentForOperator(projectOperator);
                projectOperator.recomputeSchema();

                List<Mutable<ILogicalOperator>> parentOpList = childrenToParents.get(ref);
                for (Mutable<ILogicalOperator> parentOpRef : parentOpList) {
                    AbstractLogicalOperator parentOp = (AbstractLogicalOperator) parentOpRef.getValue();
                    int index = parentOp.getInputs().indexOf(ref);
                    ILogicalOperator childOp =
                            parentOp.getOperatorTag() == LogicalOperatorTag.PROJECT ? assignOperator : projectOperator;
                    if (parentOp.getPhysicalOperator().isMicroOperator()
                            || parentOp.getOperatorTag() == LogicalOperatorTag.EXCHANGE) {
                        parentOp.getInputs().set(index, new MutableObject<>(childOp));
                    } else {
                        // If the parent operator is a hyracks operator,
                        // an extra one-to-one exchange is needed.
                        AbstractLogicalOperator exchg = new ExchangeOperator();
                        exchg.setPhysicalOperator(new OneToOneExchangePOperator());
                        exchg.setExecutionMode(childOp.getExecutionMode());
                        exchg.getInputs().add(new MutableObject<>(childOp));
                        parentOp.getInputs().set(index, new MutableObject<>(exchg));
                        context.computeAndSetTypeEnvironmentForOperator(exchg);
                        exchg.recomputeSchema();
                    }
                    context.computeAndSetTypeEnvironmentForOperator(parentOp);
                    parentOp.recomputeSchema();
                }
            }
            cleanupPlan();
            rewritten = true;
            resetPlanClusterState();
        }
        return rewritten;
    }

    private void resetPlanClusterState() {
        clusterMap.clear();
        clusterWaitForMap.clear();
        lastUsedClusterId = 0;
    }

    /**
     * Cleans up the plan after combining similar branches into one branch making sure parents & children point to
     * each other correctly.
     */
    private void cleanupPlan() {
        for (Mutable<ILogicalOperator> root : roots) {
            replicateToOutputs.clear();
            newOutputs.clear();
            findReplicateOp(root, replicateToOutputs);
            cleanup(replicateToOutputs, newOutputs);
        }
    }

    /**
     * Updates the outputs references of a replicate operator to points to the valid parents.
     * @param replicateToOutputs where the replicate operators are stored with its valid parents.
     * @param newOutputs the valid parents of replicate operator.
     */
    private void cleanup(Map<Mutable<ILogicalOperator>, BitSet> replicateToOutputs,
            List<Pair<Mutable<ILogicalOperator>, Boolean>> newOutputs) {
        replicateToOutputs.forEach((repRef, allOutputs) -> {
            newOutputs.clear();
            // get the indexes that are set in the BitSet
            allOutputs.stream().forEach(outIndex -> {
                newOutputs.add(Pair.of(((AbstractReplicateOperator) repRef.getValue()).getOutputs().get(outIndex),
                        ((AbstractReplicateOperator) repRef.getValue()).getOutputMaterializationFlags()[outIndex]));
            });
            ((AbstractReplicateOperator) repRef.getValue()).setOutputs(newOutputs);
        });
    }

    /**
     * Collects all replicate operator starting from {@param parent} and all its descendants and keeps track of the
     * valid parents of a replicate operator. The indexes of valid parents will be set in the BitSet.
     * @param parent the current operator in consideration for which we want to find replicate op children.
     * @param replicateToOutputs where the replicate operators will be stored with all its parents (valid & invalid).
     */
    private void findReplicateOp(Mutable<ILogicalOperator> parent,
            Map<Mutable<ILogicalOperator>, BitSet> replicateToOutputs) {
        List<Mutable<ILogicalOperator>> children = parent.getValue().getInputs();
        for (Mutable<ILogicalOperator> childRef : children) {
            AbstractLogicalOperator child = (AbstractLogicalOperator) childRef.getValue();
            if (child.getOperatorTag() == LogicalOperatorTag.REPLICATE
                    || child.getOperatorTag() == LogicalOperatorTag.SPLIT) {
                AbstractReplicateOperator replicateChild = (AbstractReplicateOperator) child;
                int parentIndex = replicateChild.getOutputs().indexOf(parent);
                if (parentIndex >= 0) {
                    BitSet replicateValidOutputs = replicateToOutputs.get(childRef);
                    if (replicateValidOutputs == null) {
                        replicateValidOutputs = new BitSet();
                        replicateToOutputs.put(childRef, replicateValidOutputs);
                    }
                    replicateValidOutputs.set(parentIndex);
                }
            }
            findReplicateOp(childRef, replicateToOutputs);
        }
    }

    private void genCandidates() throws AlgebricksException {
        List<List<Mutable<ILogicalOperator>>> previousEquivalenceClasses = new ArrayList<>();
        boolean grown = true;
        while (equivalenceClasses.size() > 0 && grown) {
            previousEquivalenceClasses.clear();
            for (List<Mutable<ILogicalOperator>> candidates : equivalenceClasses) {
                List<Mutable<ILogicalOperator>> candidatesCopy = new ArrayList<>(candidates);
                previousEquivalenceClasses.add(candidatesCopy);
            }
            List<Mutable<ILogicalOperator>> currentLevelOpRefs = new ArrayList<>();
            grown = false;
            for (List<Mutable<ILogicalOperator>> candidates : equivalenceClasses) {
                if (candidates.size() > 0) {
                    for (Mutable<ILogicalOperator> opRef : candidates) {
                        List<Mutable<ILogicalOperator>> refs = childrenToParents.get(opRef);
                        if (refs != null) {
                            currentLevelOpRefs.addAll(refs);
                        }
                    }
                }
                if (currentLevelOpRefs.size() == 0) {
                    continue;
                }
                grown |= candidatesGrow(currentLevelOpRefs, candidates);
            }
            if (currentLevelOpRefs.size() == 0) {
                break;
            }

            for (int i = equivalenceClasses.size() - 1; i >= 0; i--) {
                for (int j = i - 1; j >= 0; j--) {
                    if (equivalenceClasses.get(i).equals(equivalenceClasses.get(j))) {
                        equivalenceClasses.remove(i);
                        break;
                    }
                }
            }
            prune();
        }
        if (equivalenceClasses.size() < 1 && previousEquivalenceClasses.size() > 0) {
            equivalenceClasses.addAll(previousEquivalenceClasses);
            prune();
        }
    }

    private void topDownMaterialization(List<Mutable<ILogicalOperator>> tops) {
        List<Mutable<ILogicalOperator>> candidates = new ArrayList<>();
        List<Mutable<ILogicalOperator>> nextLevel = new ArrayList<>();
        for (Mutable<ILogicalOperator> op : tops) {
            for (Mutable<ILogicalOperator> opRef : op.getValue().getInputs()) {
                List<Mutable<ILogicalOperator>> opRefList = childrenToParents.get(opRef);
                if (opRefList == null) {
                    opRefList = new ArrayList<>();
                    childrenToParents.put(opRef, opRefList);
                    nextLevel.add(opRef);
                }
                opRefList.add(op);
            }
            if (op.getValue().getInputs().isEmpty()) {
                candidates.add(op);
            }
        }
        if (!equivalenceClasses.isEmpty()) {
            equivalenceClasses.get(0).addAll(candidates);
        } else {
            equivalenceClasses.add(candidates);
        }
        if (!nextLevel.isEmpty()) {
            topDownMaterialization(nextLevel);
        }
    }

    private boolean candidatesGrow(List<Mutable<ILogicalOperator>> opList, List<Mutable<ILogicalOperator>> candidates) {
        List<Mutable<ILogicalOperator>> previousCandidates = new ArrayList<>(candidates);
        candidates.clear();
        for (Mutable<ILogicalOperator> op : opList) {
            List<Mutable<ILogicalOperator>> inputs = op.getValue().getInputs();
            boolean validCandidate = false;
            for (int i = 0; i < inputs.size(); i++) {
                Mutable<ILogicalOperator> inputRef = inputs.get(i);
                for (Mutable<ILogicalOperator> candidate : previousCandidates) {
                    // if current input is in candidates
                    if (inputRef.getValue().equals(candidate.getValue())) {
                        if (inputs.size() == 1) {
                            validCandidate = true;
                        } else {
                            BitSet candidateInputBitMap = opToCandidateInputs.get(op);
                            if (candidateInputBitMap == null) {
                                candidateInputBitMap = new BitSet(inputs.size());
                                opToCandidateInputs.put(op, candidateInputBitMap);
                            }
                            candidateInputBitMap.set(i);
                            if (candidateInputBitMap.cardinality() == inputs.size()) {
                                validCandidate = true;
                            }
                        }
                        break;
                    }
                }
            }
            if (!validCandidate) {
                continue;
            }
            if (!candidates.contains(op)) {
                candidates.add(op);
            }
        }
        if (candidates.isEmpty()) {
            candidates.addAll(previousCandidates);
            return false;
        }
        return true;
    }

    private void prune() throws AlgebricksException {
        List<List<Mutable<ILogicalOperator>>> previousEquivalenceClasses = new ArrayList<>();
        for (List<Mutable<ILogicalOperator>> candidates : equivalenceClasses) {
            List<Mutable<ILogicalOperator>> candidatesCopy = new ArrayList<>(candidates);
            previousEquivalenceClasses.add(candidatesCopy);
        }
        equivalenceClasses.clear();
        for (List<Mutable<ILogicalOperator>> candidates : previousEquivalenceClasses) {
            boolean[] reserved = new boolean[candidates.size()];
            for (int i = candidates.size() - 1; i >= 0; i--) {
                if (!reserved[i]) {
                    List<Mutable<ILogicalOperator>> equivalentClass = new ArrayList<>();
                    ILogicalOperator candidate = candidates.get(i).getValue();
                    equivalentClass.add(candidates.get(i));
                    for (int j = i - 1; j >= 0; j--) {
                        ILogicalOperator peer = candidates.get(j).getValue();
                        boolean isomorphic = candidate.getInputs().size() > 1
                                ? IsomorphismUtilities.isOperatorIsomorphicPlanSegment(candidate, peer)
                                : IsomorphismUtilities.isOperatorIsomorphic(candidate, peer);
                        if (isomorphic) {
                            reserved[i] = true;
                            reserved[j] = true;
                            equivalentClass.add(candidates.get(j));
                        }
                    }
                    if (equivalentClass.size() > 1) {
                        equivalenceClasses.add(equivalentClass);
                        Collections.reverse(equivalentClass);
                    }
                }
            }
            for (int i = candidates.size() - 1; i >= 0; i--) {
                if (!reserved[i]) {
                    candidates.remove(i);
                }
            }
        }
    }

    private boolean[] computeMaterilizationFlags(List<Mutable<ILogicalOperator>> group) {
        for (Mutable<ILogicalOperator> root : roots) {
            computeClusters(null, root, new MutableInt(++lastUsedClusterId));
        }
        boolean[] materializationFlags = new boolean[group.size()];
        boolean worthMaterialization = worthMaterialization(group.get(0));
        boolean requiresMaterialization;
        // get clusterIds for each candidate in the group
        List<Integer> groupClusterIds = new ArrayList<>(group.size());
        for (int i = 0; i < group.size(); i++) {
            groupClusterIds.add(clusterMap.get(group.get(i)).getValue());
        }
        for (int i = group.size() - 1; i >= 0; i--) {
            requiresMaterialization = requiresMaterialization(groupClusterIds, i);
            if (requiresMaterialization && !worthMaterialization) {
                group.remove(i);
                groupClusterIds.remove(i);
            }
            materializationFlags[i] = requiresMaterialization;
        }
        if (group.size() < 2) {
            group.clear();
        }
        // if does not worth materialization, the flags for the remaining candidates should be false
        return worthMaterialization ? materializationFlags : new boolean[group.size()];
    }

    private boolean requiresMaterialization(List<Integer> groupClusterIds, int index) {
        Integer clusterId = groupClusterIds.get(index);
        BitSet blockingClusters = new BitSet();
        getAllBlockingClusterIds(clusterId, blockingClusters);
        if (!blockingClusters.isEmpty()) {
            for (int i = 0; i < groupClusterIds.size(); i++) {
                if (i == index) {
                    continue;
                }
                if (blockingClusters.get(groupClusterIds.get(i))) {
                    return true;
                }
            }
        }
        return false;
    }

    private void getAllBlockingClusterIds(int clusterId, BitSet blockingClusters) {
        BitSet waitFor = clusterWaitForMap.get(clusterId);
        if (waitFor != null) {
            for (int i = waitFor.nextSetBit(0); i >= 0; i = waitFor.nextSetBit(i + 1)) {
                getAllBlockingClusterIds(i, blockingClusters);
            }
            blockingClusters.or(waitFor);
        }
    }

    private void computeClusters(Mutable<ILogicalOperator> parentRef, Mutable<ILogicalOperator> opRef,
            MutableInt currentClusterId) {
        // only replicate or split operator has multiple outputs
        int outputIndex = 0;
        if (opRef.getValue().getOperatorTag() == LogicalOperatorTag.REPLICATE
                || opRef.getValue().getOperatorTag() == LogicalOperatorTag.SPLIT) {
            AbstractReplicateOperator rop = (AbstractReplicateOperator) opRef.getValue();
            List<Mutable<ILogicalOperator>> outputs = rop.getOutputs();
            for (outputIndex = 0; outputIndex < outputs.size(); outputIndex++) {
                if (outputs.get(outputIndex).equals(parentRef)) {
                    break;
                }
            }
        }
        AbstractLogicalOperator aop = (AbstractLogicalOperator) opRef.getValue();
        Pair<int[], int[]> labels = aop.getPhysicalOperator().getInputOutputDependencyLabels(opRef.getValue());
        List<Mutable<ILogicalOperator>> inputs = opRef.getValue().getInputs();
        for (int i = 0; i < inputs.size(); i++) {
            Mutable<ILogicalOperator> inputRef = inputs.get(i);
            if (labels.getRight()[outputIndex] == 1 && labels.getLeft()[i] == 0) { // 1 -> 0
                if (labels.getRight().length == 1) {
                    clusterMap.put(opRef, currentClusterId);
                    // start a new cluster
                    MutableInt newClusterId = new MutableInt(++lastUsedClusterId);
                    computeClusters(opRef, inputRef, newClusterId);
                    BitSet waitForList = clusterWaitForMap.get(currentClusterId.getValue());
                    if (waitForList == null) {
                        waitForList = new BitSet();
                        clusterWaitForMap.put(currentClusterId.getValue(), waitForList);
                    }
                    waitForList.set(newClusterId.getValue());
                }
            } else { // 0 -> 0 and 1 -> 1
                MutableInt prevClusterId = clusterMap.get(opRef);
                if (prevClusterId == null || prevClusterId.getValue().equals(currentClusterId.getValue())) {
                    clusterMap.put(opRef, currentClusterId);
                    computeClusters(opRef, inputRef, currentClusterId);
                } else {
                    // merge prevClusterId and currentClusterId: update all the map entries that has currentClusterId to prevClusterId
                    for (BitSet bs : clusterWaitForMap.values()) {
                        if (bs.get(currentClusterId.getValue())) {
                            bs.clear(currentClusterId.getValue());
                            bs.set(prevClusterId.getValue());
                        }
                    }
                    clusterWaitForMap.remove(currentClusterId.getValue());
                    currentClusterId.setValue(prevClusterId.getValue());
                }
            }
        }
    }

    protected boolean worthMaterialization(Mutable<ILogicalOperator> candidate) {
        AbstractLogicalOperator aop = (AbstractLogicalOperator) candidate.getValue();
        if (aop.getPhysicalOperator().expensiveThanMaterialization()) {
            return true;
        }
        List<Mutable<ILogicalOperator>> inputs = candidate.getValue().getInputs();
        for (Mutable<ILogicalOperator> inputRef : inputs) {
            if (worthMaterialization(inputRef)) {
                return true;
            }
        }
        return false;
    }
}
