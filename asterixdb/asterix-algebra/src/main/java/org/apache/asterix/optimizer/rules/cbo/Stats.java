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

package org.apache.asterix.optimizer.rules.cbo;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import org.apache.asterix.compiler.provider.IRuleSetFactory;
import org.apache.asterix.lang.common.expression.LiteralExpr;
import org.apache.asterix.lang.common.literal.StringLiteral;
import org.apache.asterix.lang.common.util.FunctionUtil;
import org.apache.asterix.metadata.declared.DataSource;
import org.apache.asterix.metadata.declared.SampleDataSource;
import org.apache.asterix.metadata.entities.Index;
import org.apache.asterix.om.base.ADouble;
import org.apache.asterix.om.base.AInt64;
import org.apache.asterix.om.base.ARecord;
import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.om.constants.AsterixConstantValue;
import org.apache.asterix.om.exceptions.ExceptionUtil;
import org.apache.asterix.om.functions.BuiltinFunctionInfo;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.optimizer.base.AnalysisUtil;
import org.apache.asterix.optimizer.rules.am.array.AbstractOperatorFromSubplanRewrite;
import org.apache.asterix.translator.ConstantHelper;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractLogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.AggregateFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.ConstantExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.JoinProductivityAnnotation;
import org.apache.hyracks.algebricks.core.algebra.expressions.PredicateCardinalityAnnotation;
import org.apache.hyracks.algebricks.core.algebra.expressions.ScalarFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.VariableReferenceExpression;
import org.apache.hyracks.algebricks.core.algebra.functions.AlgebricksBuiltinFunctions;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractBinaryJoinOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AggregateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AssignOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.DataSourceScanOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.DistinctOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.GroupByOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.LimitOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ProjectOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SelectOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SubplanOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.visitors.VariableUtilities;
import org.apache.hyracks.algebricks.core.algebra.plan.ALogicalPlanImpl;
import org.apache.hyracks.algebricks.core.algebra.util.OperatorManipulationUtil;
import org.apache.hyracks.algebricks.core.algebra.util.OperatorPropertiesUtil;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class Stats {
    private static final Logger LOGGER = LogManager.getLogger();
    // bytes assumed for a variable whose size cannot be sampled, as JoinNode does when the sample has no rows
    private static final long EXTERNAL_RESULT_SIZE = 100;
    private final IOptimizationContext optCtx;
    private final JoinEnum joinEnum;

    private long totalCardFromSample;
    private double distinctCardFromSample;

    private final long MIN_TOTAL_SAMPLES = 1L;

    public void setTotalCardFromSample(long numSamples) {
        totalCardFromSample = numSamples;
    }

    public void setDistinctCardFromSample(double numDistinctSamples) {
        distinctCardFromSample = numDistinctSamples;
    }

    public Stats(IOptimizationContext context, JoinEnum joinE) {
        optCtx = context;
        joinEnum = joinE;
    }

    private double findJoinSelectivity(JoinCondition jc, JoinProductivityAnnotation anno,
            AbstractFunctionCallExpression joinExpr, JoinOperator jOp) throws AlgebricksException {
        List<LogicalVariable> exprUsedVars = new ArrayList<>();
        joinExpr.getUsedVariables(exprUsedVars);

        if ((jc.numLeafInputs != 2) || (exprUsedVars.size() <= 1)) {
            // we can only deal with binary joins. More checks should be in place as well such as R.a op S.a
            return 1.0;
        }

        AbstractLeafInput leaf1 = jc.getLeftSide(), leaf2 = jc.getRightSide();
        int idx1 = joinEnum.leafInputToJoinIndexMap.get(leaf1), idx2 = joinEnum.leafInputToJoinIndexMap.get(leaf2);

        if (joinEnum.jnArray[idx1].getFake()) {
            return 1.0;
        }
        if (joinEnum.jnArray[idx2].getFake()) {
            return 1.0;
        }
        double card1 = joinEnum.getJnArray()[idx1].origCardinality;
        double card2 = joinEnum.getJnArray()[idx2].origCardinality;
        if (card1 == 0.0 || card2 == 0.0) // should not happen
        {
            return 1.0;
        }

        // join sel  = leftside * productivity/(card1 * card2);
        if (anno != null) {
            int leftIndex = joinEnum.findJoinNodeIndexByName(anno.getLeftSideDataSet());
            if (leftIndex != idx1 && leftIndex != idx2) {
                // should not happen
                IWarningCollector warningCollector = joinEnum.optCtx.getWarningCollector();
                if (warningCollector.shouldWarn()) {
                    warningCollector.warn(Warning.of(joinExpr.getSourceLocation(), ErrorCode.INAPPLICABLE_HINT,
                            "productivity", "Invalid collection name/alias: " + anno.getLeftSideDataSet()));
                }
                return 1.0;
            }
            double productivity = anno.getJoinProductivity();

            if (leftIndex == idx1) {
                return productivity / card2;
            } else {
                return productivity / card1;
            }
        } else {
            Index index1 = findIndex((RealLeafInput) leaf1);
            if (index1 == null) {
                return 0.5;
            }
            Index index2 = findIndex((RealLeafInput) leaf2);
            if (index2 == null) {
                return 0.5;
            }

            boolean unnestOp1 = joinEnum.findUnnestOp(leaf1.getOp());
            boolean unnestOp2 = joinEnum.findUnnestOp(leaf2.getOp());
            boolean unnestOp = unnestOp1 || unnestOp2;

            LogicalVariable var1 = exprUsedVars.get(0);
            LogicalVariable var2 = exprUsedVars.get(1);
            // find if this join part of a composite join R.a = S.a and R.b = S.b and ...
            List<Integer> compositeJoins = new ArrayList<>();
            for (int i = 0; i < joinEnum.joinConditions.size(); i++) {
                if (Objects.equals(joinEnum.joinConditions.get(i).getDatasetSubset(), jc.getDatasetSubset())) {
                    compositeJoins.add(i);
                }
            }
            int size = compositeJoins.size();
            if (size > 1) { // for composite joins, we will always resort to joining with samples
                joinExpr = combineJoinExprs(compositeJoins);
                double sels = findJoinSelFromSamples((RealLeafInput) leaf1, (RealLeafInput) leaf2, index1, index2,
                        joinExpr, jOp);
                if (sels == 0.0) {
                    sels = 1.0 / Math.max(card1, card2);
                }
                for (int i = 0; i < compositeJoins.size(); i++) {
                    joinEnum.joinConditions.get(compositeJoins.get(i)).selectivity = sels;
                    // Later on we will make the selectivity of just one of these to be sels and the others
                    // will have a selectivity of 1.0.
                }
                return sels;
            }

            boolean okOp = acceptableOp(joinExpr.getFunctionIdentifier());
            // If there are more than 2 variables, it is not a simple join like r.a op s.a
            Index.SampleIndexDetails idxDetails1 = (Index.SampleIndexDetails) index1.getIndexDetails();
            Index.SampleIndexDetails idxDetails2 = (Index.SampleIndexDetails) index2.getIndexDetails();
            if (((idxDetails1.getSourceCardinality() < idxDetails1.getSampleCardinalityTarget())
                    || (idxDetails2.getSourceCardinality() < idxDetails2.getSampleCardinalityTarget())
                    || exprUsedVars.size() > 2) && !unnestOp && okOp) {
                double sels = findJoinSelFromSamples((RealLeafInput) joinEnum.leafInputs.get(idx1 - 1),
                        (RealLeafInput) joinEnum.leafInputs.get(idx2 - 1), index1, index2, joinExpr, jOp);
                if (sels == 0.0) {
                    sels = 1.0 / Math.max(card1, card2);
                }
                return sels;
            }
            //At this point, a single join will be treated as an EQ join even if it is not. Not ideal but no other choice
            // for example interval-overlap falls into this case. For some reason, joining samples with interval-overlap fails,
            // so defaulting to this case.
            double seln = naiveJoinSelectivity(joinExpr, card1, card2, idx1, idx2, unnestOp1, unnestOp2);
            return seln;
        }

    }

    private AbstractFunctionCallExpression combineJoinExprs(List<Integer> compositeJoins) {
        ScalarFunctionCallExpression andExpr = new ScalarFunctionCallExpression(
                BuiltinFunctions.getBuiltinFunctionInfo(AlgebricksBuiltinFunctions.AND));
        for (int i = 0; i < compositeJoins.size(); i++) {
            JoinCondition jc = joinEnum.joinConditions.get(compositeJoins.get(i));
            andExpr.getArguments().add(new MutableObject<>(jc.joinCondition));
        }
        return andExpr;
    }

    private boolean isJoinSelFromSamplesApplicable(AbstractLeafInput leafInput1, AbstractLeafInput leafInput2,
            Index index1, Index index2, LogicalVariable var1, LogicalVariable var2) throws AlgebricksException {
        Index.SampleIndexDetails details1 = (Index.SampleIndexDetails) index1.getIndexDetails();
        Index.SampleIndexDetails details2 = (Index.SampleIndexDetails) index2.getIndexDetails();
        if (details1.getSourceCardinality() >= details1.getSampleCardinalityTarget()
                && details2.getSourceCardinality() >= details2.getSampleCardinalityTarget()) {
            return false;
        }
        double numDistinct1 = computeNumDistinct(leafInput1.getOp(), var1, index1);
        if (numDistinct1 < 0) {
            return false;
        }
        double avgNumRowsPerValue1 = details1.getSourceCardinality() / numDistinct1;
        double numDistinct2 = computeNumDistinct(leafInput2.getOp(), var2, index2);
        if (numDistinct2 < 0) {
            return false;
        }
        double avgNumRowsPerValue2 = details2.getSourceCardinality() / numDistinct2;
        return avgNumRowsPerValue1 * avgNumRowsPerValue2 * Math.min(numDistinct1, numDistinct2) <= Math
                .max(Math.max(details1.getSourceCardinality(), details2.getSourceCardinality()), 750000);
    }

    private double computeNumDistinct(ILogicalOperator leafInput, LogicalVariable var, Index index)
            throws AlgebricksException {
        List<List<IAObject>> result = runSamplingQueryDistinct(this.optCtx, leafInput, var, index);
        if (result == null) {
            return -1; // Negative value indicates failure
        }
        double numDistincts = findPredicateCardinality(result, true);
        Index.SampleIndexDetails details = (Index.SampleIndexDetails) index.getIndexDetails();
        if (numDistincts == 0) {
            numDistincts = details.getSourceCardinality(); // All values are nulls
        }
        if (numDistincts == 0) {
            numDistincts = 1; // Sample is empty
        }
        return numDistincts;
    }

    //Goal is to keep expanding the list of ops here.
    private boolean acceptableOp(FunctionIdentifier functionIdentifier) {
        if (functionIdentifier.equals(AlgebricksBuiltinFunctions.NEQ)) {
            return true;
        }
        if (functionIdentifier.equals(AlgebricksBuiltinFunctions.EQ)) {
            return true;
        }
        if (functionIdentifier.equals(AlgebricksBuiltinFunctions.LT)) {
            return true;
        }
        if (functionIdentifier.equals(AlgebricksBuiltinFunctions.GT)) {
            return true;
        }
        if (functionIdentifier.equals(AlgebricksBuiltinFunctions.GE)) {
            return true;
        }
        if (functionIdentifier.equals(AlgebricksBuiltinFunctions.LE)) {
            return true;
        }
        if (functionIdentifier.equals(BuiltinFunctions.IF_MISSING_OR_NULL)) { // added this for q16 in CH2
            return true;
        }
        return false;
    }

    private double naiveJoinSelectivity(AbstractFunctionCallExpression joinExpr, double card1, double card2, int idx1,
            int idx2, boolean unnestOp1, boolean unnestOp2) throws AlgebricksException {
        AbstractLeafInput leafInput;

        if (unnestOp1) {// we cannot choose teh side with an array as we need the unnesting scaling factor also.
            // have to see if there are other alternatives later
            leafInput = joinEnum.leafInputs.get(idx2 - 1);
        } else if (unnestOp2) {
            leafInput = joinEnum.leafInputs.get(idx1 - 1);
        } else {
            // choose the smaller side sample; better results this way for sure!
            if (card1 < card2) {
                leafInput = joinEnum.leafInputs.get(idx1 - 1);
            } else {
                leafInput = joinEnum.leafInputs.get(idx2 - 1);
            }
        }
        Index index = findIndex((RealLeafInput) leafInput);
        if (index == null) {
            return 1.0;
        }
        // the join key of the chosen side is an expression, not necessarily a column; count its distinct values
        ILogicalExpression joinKeyExpr = findSampledSideJoinKeyExpr(leafInput.getOp(), joinExpr);
        if (joinKeyExpr == null) {
            return 1.0;
        }
        List<List<IAObject>> result = runSamplingQueryDistinct(this.optCtx, leafInput.getOp(), joinKeyExpr, index);
        if (result == null) {
            return 1.0;
        }

        double estDistinctCardinalityFromSample = findPredicateCardinality(result, true);
        if (estDistinctCardinalityFromSample == 0) {
            estDistinctCardinalityFromSample = 1; // just in case
        }
        Index.SampleIndexDetails details = (Index.SampleIndexDetails) index.getIndexDetails();
        double numDistincts;
        // if the table is smaller than the sample size, there is no need to use the estimator
        //                                            getSampleCardinalityTarget() equals 1063 or 4252 or 17008
        if (details.getSourceCardinality() <= details.getSampleCardinalityTarget()) {
            numDistincts = estDistinctCardinalityFromSample;
        } else { // when the number of distincts is smaller than approx 25% of the sample size, then we do not
            // then we do not need to call the estimator. This is a good heuristic. This was obtained by looking at the graph
            // of d = D ( 1 - e^(-getSampleCardinalityTarget/D) ; d = estDistinctCardinalityFromSample; D = actual number of distincts
            if (estDistinctCardinalityFromSample <= 0.25 * details.getSampleCardinalityTarget()) {
                numDistincts = estDistinctCardinalityFromSample;
            } else {
                numDistincts = secondDistinctEstimator(estDistinctCardinalityFromSample, index);
            }
        }
        if (numDistincts > details.getSourceCardinality()) {
            numDistincts = details.getSourceCardinality(); // cannot exceed table cardinality
        }
        LOGGER.info("***naive join selectivity: distinct({}) = {} from sample; selectivity = {}***", joinKeyExpr,
                numDistincts, 1.0 / numDistincts);
        return 1.0 / numDistincts; // this is the expected selectivity for joins for Fk-PK and Fk-Fk joins
    }

    /**
     * Returns the join-key expression of the side of {@code joinExpr} that {@code leafInputOp} produces,
     * or {@code null} when that side cannot be identified.
     * <p>
     * {@link #naiveJoinSelectivity} estimates the join selectivity as {@code 1/distinct(join key)} of one
     * side, computed from that side's sample. The join key of a side is in general an <em>expression</em>,
     * not a column: in {@code R.a * R.b mod 100 = S.c} the key of R is {@code R.a * R.b mod 100}. It used
     * to be assumed that the predicate's used variables pair up positionally with the two leaf inputs of
     * the join -- the first used variable with the first leaf input, the second with the second one --
     * which only holds for the shape {@code R.a op S.b}. When one side is computed, that side contributes
     * more than one used variable (the defining ASSIGN is inlined into the predicate by
     * {@code JoinEnum.findJoinConditionsAndDoTC}), and the positional pairing then hands back a variable
     * that the chosen leaf input does not even produce.
     * <p>
     * The argument of the binary predicate whose used variables are all live in {@code leafInputOp}
     * <em>is</em> that side's join key, so it is identified from liveness rather than from position, and
     * the two arguments are required to partition cleanly across the two sides. {@code null} is returned
     * when the predicate is not binary, when neither argument's variables are all live in the chosen leaf
     * input, or when one argument mixes variables of both sides -- in all of those cases the sample of this
     * leaf input cannot yield the distinct count of a join key, and the caller falls back to its default
     * selectivity.
     */
    private static ILogicalExpression findSampledSideJoinKeyExpr(ILogicalOperator leafInputOp,
            AbstractFunctionCallExpression joinExpr) throws AlgebricksException {
        List<Mutable<ILogicalExpression>> args = joinExpr.getArguments();
        if (args.size() != 2) {
            // not a binary comparison; there is no "the other side" to attribute the remaining variables to
            return null;
        }
        List<LogicalVariable> liveVars = liveVariablesOf(leafInputOp);
        ILogicalExpression arg0 = args.get(0).getValue(), arg1 = args.get(1).getValue();
        List<LogicalVariable> argVars0 = usedVariablesOf(arg0), argVars1 = usedVariablesOf(arg1);
        // an argument belongs to this side only if it has variables and every one of them is live here; it
        // belongs to the other side only if none of its variables is live here. A constant argument belongs
        // to neither, and an argument mixing variables of both sides belongs to neither.
        if (isFromThisSide(argVars0, liveVars) && isFromOtherSide(argVars1, liveVars)) {
            return arg0;
        }
        if (isFromThisSide(argVars1, liveVars) && isFromOtherSide(argVars0, liveVars)) {
            return arg1;
        }
        return null;
    }

    private static boolean isFromThisSide(List<LogicalVariable> argVars, List<LogicalVariable> liveVars) {
        return !argVars.isEmpty() && liveVars.containsAll(argVars);
    }

    private static boolean isFromOtherSide(List<LogicalVariable> argVars, List<LogicalVariable> liveVars) {
        return !argVars.isEmpty() && argVars.stream().noneMatch(liveVars::contains);
    }

    private double findJoinSelFromSamples(RealLeafInput left, RealLeafInput right, Index index1, Index index2,
            AbstractFunctionCallExpression joinExpr, JoinOperator join) throws AlgebricksException {
        AbstractBinaryJoinOperator abjoin = join.getAbstractJoinOp();
        Pair<ILogicalOperator, Double> leftOutput = replaceDataSourceWithSample(left.getOp(), index1, joinExpr);
        ILogicalOperator originalLeft = abjoin.getInputs().get(0).getValue();
        ILogicalOperator originalRight = abjoin.getInputs().get(1).getValue();
        abjoin.getInputs().get(0).setValue(leftOutput.getLeft());
        Pair<ILogicalOperator, Double> rightOutput = replaceDataSourceWithSample(right.getOp(), index2, joinExpr);
        abjoin.getInputs().get(1).setValue(rightOutput.getLeft());
        abjoin.getCondition().setValue(joinExpr);
        List<List<IAObject>> result = runSamplingQuery(optCtx, abjoin);
        double estCardSample = findPredicateCardinality(result, false);
        double sel = estCardSample / leftOutput.getRight() / rightOutput.getRight();

        abjoin.getInputs().get(0).setValue(originalLeft);
        abjoin.getInputs().get(1).setValue(originalRight);
        return sel;
    }

    private Pair<ILogicalOperator, Double> replaceDataSourceWithSample(ILogicalOperator op, Index index,
            AbstractFunctionCallExpression joinExpr) throws AlgebricksException {
        ILogicalOperator selOp = OperatorManipulationUtil.bottomUpCopyOperators(op);
        if (!(joinExpr.getFunctionIdentifier().equals(AlgebricksBuiltinFunctions.EQ))) {
            // add a limit operator to restrict the number of tuples on each side of the join to 1000
            AsterixConstantValue cnstVal = new AsterixConstantValue(new AInt64(1000));
            ConstantExpression constantExpression = new ConstantExpression(cnstVal);
            LimitOperator lo = new LimitOperator(constantExpression, false);
            lo.getInputs().add(new MutableObject<>(selOp));
            selOp = lo;
        }
        // must set all the Sel operators to be true, otherwise we will be multiplying the single table sels also here.
        storeSelectConditionsAndMakeThemTrue(selOp, null);
        ILogicalOperator parent = OperatorUtils.findDataSourceScanOperatorParent(selOp);
        DataSourceScanOperator scanOp = (DataSourceScanOperator) parent.getInputs().get(0).getValue();
        Index.SampleIndexDetails idxDetails = (Index.SampleIndexDetails) index.getIndexDetails();
        double origDatasetCard = idxDetails.getSourceCardinality();
        double sampleCard = Math.min(idxDetails.getSampleCardinalityTarget(), origDatasetCard);

        // replace the dataScanSourceOperator with the sampling source
        SampleDataSource sampledatasource = OperatorUtils.getSampleDataSource(scanOp, optCtx);
        scanOp.setDataSource(sampledatasource);
        parent.getInputs().get(0).setValue(scanOp);
        Pair<ILogicalOperator, Double> retVal = Pair.of(selOp, sampleCard);

        return retVal;
    }

    // The expression we get may not be a base condition. It could be comprised of ors and ands and nots. So have to
    //recursively find the overall selectivity.
    private double getSelectivityFromAnnotation(JoinCondition jc, AbstractFunctionCallExpression afcExpr, boolean join,
            boolean singleDatasetPreds, JoinOperator jOp) throws AlgebricksException {
        double sel = 1.0;
        if (afcExpr.getFunctionIdentifier().equals(AlgebricksBuiltinFunctions.OR)) {
            double orSel = 0.0;
            for (int i = 0; i < afcExpr.getArguments().size(); i++) {
                ILogicalExpression lexpr = afcExpr.getArguments().get(i).getValue();
                if (lexpr.getExpressionTag().equals(LogicalExpressionTag.FUNCTION_CALL)) {
                    sel = getSelectivityFromAnnotation(jc,
                            (AbstractFunctionCallExpression) afcExpr.getArguments().get(i).getValue(), join,
                            singleDatasetPreds, jOp);
                    orSel = orSel + sel - orSel * sel;
                }
            }
            return orSel;
        } else if (afcExpr.getFunctionIdentifier().equals(AlgebricksBuiltinFunctions.AND)) {
            double andSel = 1.0;
            for (int i = 0; i < afcExpr.getArguments().size(); i++) {
                ILogicalExpression lexpr = afcExpr.getArguments().get(i).getValue();
                if (lexpr.getExpressionTag().equals(LogicalExpressionTag.FUNCTION_CALL)) {
                    sel = getSelectivityFromAnnotation(jc,
                            (AbstractFunctionCallExpression) afcExpr.getArguments().get(i).getValue(), join,
                            singleDatasetPreds, jOp);
                    andSel *= sel;
                }
            }
            return andSel;
        } else if (afcExpr.getFunctionIdentifier().equals(AlgebricksBuiltinFunctions.NOT)) {
            ILogicalExpression lexpr = afcExpr.getArguments().get(0).getValue();
            if (lexpr.getExpressionTag().equals(LogicalExpressionTag.FUNCTION_CALL)) {
                sel = getSelectivityFromAnnotation(jc,
                        (AbstractFunctionCallExpression) afcExpr.getArguments().get(0).getValue(), join,
                        singleDatasetPreds, jOp);
                // We want to return 1.0 and not 0.0 if there was no annotation
                return (sel == 1.0) ? 1.0 : 1.0 - sel;
            }
        }

        double s;
        PredicateCardinalityAnnotation pca = afcExpr.getAnnotation(PredicateCardinalityAnnotation.class);
        if (!join) {
            if (pca != null) {
                s = pca.getSelectivity();
                if (s <= 0 || s >= 1) {
                    IWarningCollector warningCollector = joinEnum.optCtx.getWarningCollector();
                    if (warningCollector.shouldWarn()) {
                        warningCollector.warn(Warning.of(afcExpr.getSourceLocation(), ErrorCode.INAPPLICABLE_HINT,
                                "selectivity", "Selectivity specified: " + s
                                        + ", has to be a decimal value greater than 0 and less than 1"));
                    }
                } else {
                    sel *= s;
                }
            } else if (singleDatasetPreds) {
                // Single dataset predicates inside join predicates will have a selectivity annotation.
                // If the annotation is not present, return -1, so we don't overwrite previously
                // computed selectivity.
                return -1;
            }
        } else {
            JoinProductivityAnnotation jpa = afcExpr.getAnnotation(JoinProductivityAnnotation.class);
            if (jc.selectivity == -1.0) {
                s = findJoinSelectivity(jc, jpa, afcExpr, jOp);
                sel *= s;
            }
        }

        List<LogicalVariable> usedVars = new ArrayList<>();
        usedVars.clear();
        afcExpr.getUsedVariables(usedVars);
        if (join && sel == 1.0 && usedVars.size() == 1) {
            // assume no selectivity was assigned
            joinEnum.singleDatasetPreds.add(afcExpr);
        }
        return sel;
    }

    protected double getSelectivityFromAnnotationMain(JoinCondition jc, ILogicalExpression expr, boolean join,
            boolean singleDatasetPreds, JoinOperator jOp) throws AlgebricksException {
        double sel = 1.0;

        ILogicalExpression leExpr;

        if (jc != null)
            leExpr = jc.joinCondition;
        else
            leExpr = expr;

        if (leExpr.getExpressionTag().equals(LogicalExpressionTag.FUNCTION_CALL)) {
            AbstractFunctionCallExpression afcExpr = (AbstractFunctionCallExpression) leExpr;
            sel = getSelectivityFromAnnotation(jc, afcExpr, join, singleDatasetPreds, jOp);
        }

        return sel;
    }

    // The next two routines should be combined and made more general
    protected double getSelectivity(ILogicalOperator op, boolean join) throws AlgebricksException {
        double sel = 1.0; // safe to return 1 if there is no annotation

        if (op == null) {
            return sel;
        }

        // find all the selectOperators here.
        while (op.getOperatorTag() != LogicalOperatorTag.EMPTYTUPLESOURCE) {
            if (op.getOperatorTag() == LogicalOperatorTag.SELECT) {
                SelectOperator selOper = (SelectOperator) op;
                sel *= getSelectivityFromAnnotationMain(null, selOper.getCondition().getValue(), join, false, null);
            }
            if (op.getOperatorTag() == LogicalOperatorTag.SUBPLAN) {
                sel *= getSelectivity((SubplanOperator) op);
            }
            op = op.getInputs().get(0).getValue();
        }
        return sel;
    }

    private double getSelectivity(SubplanOperator subplanOp) throws AlgebricksException {
        double sel = 1.0; // safe to return 1 if there is no annotation
        //ILogicalOperator op = subplanOp;
        ILogicalOperator op = subplanOp.getNestedPlans().get(0).getRoots().get(0).getValue();
        while (true) {
            if (op.getOperatorTag() == LogicalOperatorTag.SELECT) {
                SelectOperator selOper = (SelectOperator) op;
                sel *= getSelectivityFromAnnotationMain(null, selOper.getCondition().getValue(), false, false, null);
            }
            if (op.getInputs().size() > 0) {
                op = op.getInputs().get(0).getValue();
            } else {
                break;
            }
        }
        return sel;
    }

    private List<ILogicalOperator> countOps(ILogicalOperator op, LogicalOperatorTag tag) {
        List<ILogicalOperator> ops = new ArrayList<>();

        while (op != null && op.getOperatorTag() != LogicalOperatorTag.EMPTYTUPLESOURCE) {
            if (op.getOperatorTag().equals(tag)) {
                ops.add(op);
            }
            op = op.getInputs().get(0).getValue();
        }
        return ops;
    }

    private AggregateOperator findAggOp(ILogicalOperator op, ILogicalExpression exp) throws AlgebricksException {
        ContainsExpressionVisitor visitor = new ContainsExpressionVisitor();
        SubplanOperator subOp;
        while (op != null && op.getOperatorTag() != LogicalOperatorTag.EMPTYTUPLESOURCE) {
            if (op.getOperatorTag().equals(LogicalOperatorTag.SUBPLAN)) {
                subOp = (SubplanOperator) op;
                ILogicalOperator nextOp = subOp.getNestedPlans().get(0).getRoots().get(0).getValue();
                if (nextOp.getOperatorTag() == LogicalOperatorTag.AGGREGATE)
                    return (AggregateOperator) nextOp;
            }
            op = op.getInputs().get(0).getValue();
        }
        return null;
    }

    protected SelectOperator findSelectOpWithExpr(ILogicalOperator op, ILogicalExpression exp)
            throws AlgebricksException {
        ContainsExpressionVisitor visitor = new ContainsExpressionVisitor();
        SubplanOperator subOp;
        ILogicalOperator currentOp = op;
        while (currentOp != null && currentOp.getOperatorTag() != LogicalOperatorTag.EMPTYTUPLESOURCE) {
            if (currentOp.getOperatorTag().equals(LogicalOperatorTag.SELECT)) {
                ILogicalOperator nextOp = currentOp.getInputs().get(0).getValue();
                if (nextOp.getOperatorTag().equals(LogicalOperatorTag.SUBPLAN)) {
                    subOp = (SubplanOperator) nextOp;
                    ILogicalOperator childOp = subOp.getNestedPlans().get(0).getRoots().get(0).getValue();
                    while (childOp != null) {
                        visitor.setExpression(exp);
                        if (childOp.acceptExpressionTransform(visitor)) {
                            return (SelectOperator) currentOp;
                        }
                        if (childOp.getInputs().isEmpty()) {
                            break;
                        }
                        childOp = childOp.getInputs().get(0).getValue();
                    }
                } else {
                    visitor.setExpression(exp);
                    if (currentOp.acceptExpressionTransform(visitor)) {
                        return (SelectOperator) currentOp;
                    }
                }
            }
            currentOp = currentOp.getInputs().get(0).getValue();
        }
        return null;
    }

    // For the otherSelOp, leave the selection condition the same but all other selects and subplan selects should be marked true
    private List<ILogicalExpression> storeSelectConditionsAndMakeThemTrue(ILogicalOperator op,
            SelectOperator otherSelOp) {
        List<ILogicalExpression> selExprs = new ArrayList<>();
        ILogicalOperator currentOp = op;
        while (currentOp != null && currentOp.getOperatorTag() != LogicalOperatorTag.EMPTYTUPLESOURCE) {
            if (currentOp.getOperatorTag().equals(LogicalOperatorTag.SELECT)) {
                SelectOperator selOp = (SelectOperator) currentOp;
                if (selOp != otherSelOp) {
                    selExprs.add(selOp.getCondition().getValue());
                    selOp.getCondition().setValue(ConstantExpression.TRUE);
                }
            }
            currentOp = currentOp.getInputs().get(0).getValue();
        }
        return selExprs;
    }

    private void restoreAllSelectConditions(ILogicalOperator op, List<ILogicalExpression> selExprs,
            ILogicalOperator otherSelOp) {
        int i = 0;
        ILogicalOperator currentOp = op;
        while (currentOp != null && currentOp.getOperatorTag() != LogicalOperatorTag.EMPTYTUPLESOURCE) {
            if (currentOp.getOperatorTag().equals(LogicalOperatorTag.SELECT)) {
                SelectOperator selOp = (SelectOperator) currentOp;
                if (selOp != otherSelOp) {
                    selOp.getCondition().setValue(selExprs.get(i));
                    i++;
                }
            }
            currentOp = currentOp.getInputs().get(0).getValue();
        }
    }

    protected double findSelectivityForThisPredicate(SelectOperator selOp, AbstractFunctionCallExpression exp,
            boolean arrayIndex) throws AlgebricksException {
        // replace the SelOp.condition with the new exp and replace it at the end
        // The Selop here is the start of the leafInput.

        ILogicalOperator parent = OperatorUtils.findDataSourceScanOperatorParent(selOp);
        DataSourceScanOperator scanOp = (DataSourceScanOperator) parent.getInputs().get(0).getValue();

        if (scanOp == null) {
            return 1.0; // what happens to the cards and sizes then? this may happen in case of in lists
        }

        Index index = OperatorUtils.findSampleIndex(scanOp, optCtx);
        if (index == null) {
            return 1.0;
        }

        Index.SampleIndexDetails idxDetails = (Index.SampleIndexDetails) index.getIndexDetails();
        double origDatasetCard = idxDetails.getSourceCardinality();
        double sampleCard = Math.min(idxDetails.getSampleCardinalityTarget(), origDatasetCard);
        ExceptionUtil.warnEmptySamples(sampleCard, scanOp.getSourceLocation(), optCtx);

        // replace the dataScanSourceOperator with the sampling source
        SampleDataSource sampledatasource = OperatorUtils.getSampleDataSource(scanOp, optCtx);
        DataSourceScanOperator deepCopyofScan =
                (DataSourceScanOperator) OperatorManipulationUtil.bottomUpCopyOperators(scanOp);
        deepCopyofScan.setDataSource(sampledatasource);

        List<ILogicalOperator> subPlans = countOps(selOp, LogicalOperatorTag.SUBPLAN);
        int numSubplans = subPlans.size();
        List<ILogicalOperator> selOps = countOps(selOp, LogicalOperatorTag.SELECT);
        int numSelects = selOps.size();
        int nonSubplanSelects = numSelects - numSubplans;

        List<List<IAObject>> result;
        parent.getInputs().get(0).setValue(deepCopyofScan);

        if (numSelects == 1 && numSubplans == 0) { // just switch the predicates; the simplest case. There should be no other case if subplans were canonical
            ILogicalExpression saveExprs = selOp.getCondition().getValue();
            selOp.getCondition().setValue(exp);
            result = runSamplingQuery(optCtx, selOp);
            selOp.getCondition().setValue(saveExprs);
        } else {
            if (numSubplans == 1 && nonSubplanSelects == 0) {
                AggregateOperator aggOp = findAggOp(selOp, exp);
                if (aggOp.getExpressions().size() > 1) {
                    // ANY and EVERY IN query; for selectivity purposes, we need to transform this into a ANY IN query
                    SelectOperator newSelOp = (SelectOperator) OperatorManipulationUtil.bottomUpCopyOperators(selOp);
                    aggOp = findAggOp(newSelOp, exp);
                    ILogicalOperator input = aggOp.getInputs().get(0).getValue();
                    SelectOperator condition = (SelectOperator) OperatorManipulationUtil
                            .bottomUpCopyOperators(AbstractOperatorFromSubplanRewrite.getSelectFromPlan(aggOp));
                    //push this condition below aggOp.
                    aggOp.getInputs().get(0).setValue(condition);
                    condition.getInputs().get(0).setValue(input);
                    ILogicalExpression newExp2 = newSelOp.getCondition().getValue();
                    if (newExp2.getExpressionTag() == LogicalExpressionTag.FUNCTION_CALL) {
                        AbstractFunctionCallExpression afce = (AbstractFunctionCallExpression) newExp2;
                        afce.getArguments().get(1).setValue(ConstantExpression.TRUE);
                    }
                    result = runSamplingQuery(optCtx, newSelOp); // no need to switch anything
                } else {
                    result = runSamplingQuery(optCtx, selOp);
                }
            } else {
                SelectOperator selOp2 = findSelectOpWithExpr(selOp, exp);
                List<ILogicalExpression> selExprs;
                selExprs = storeSelectConditionsAndMakeThemTrue(selOp, selOp2); // all these will be marked true and will be resorted later.
                result = runSamplingQuery(optCtx, selOp);
                restoreAllSelectConditions(selOp, selExprs, selOp2);
            }
        }

        double predicateCardinality = findPredicateCardinality(result, false);
        predicateCardinality = Math.max(predicateCardinality, 0.0001);

        if (arrayIndex) {
            // In case of array predicates, the sample cardinality should be computed as
            // the number of unnested array elements. Run a second sampling query to compute this.
            // The query should already have the unnest operation, so simply replace the select clause with TRUE
            // to get the unnested cardinality from the sample.
            // Example query: SELECT count(*) as revenue
            //                FROM   orders o, o.o_orderline ol
            //                WHERE  ol.ol_delivery_d  >= '2016-01-01 00:00:00.000000'
            //                  AND  ol.ol_delivery_d < '2017-01-01 00:00:00.000000';
            // ol_delivery_d is part of the array o_orderline
            // To get the unnested cardinality,we run the following query on the sample:
            // SELECT count(*) as revenue
            // FROM   orders o, o.o_orderline ol
            // WHERE  TRUE;
            sampleCard = computeUnnestedOriginalCardinality(selOp, 0, 0, 0);
        }
        // switch  the scanOp back
        parent.getInputs().get(0).setValue(scanOp);

        double sel;

        if (sampleCard >= 1.0) {
            sel = (double) predicateCardinality / sampleCard;
        } else {
            sel = 0.0;
        }
        return sel;
    }

    public double findPredicateCardinality(List<List<IAObject>> result, boolean project) {
        if (project) {
            ARecord record = (ARecord) (((IAObject) ((List<IAObject>) (result.get(0))).get(0)));
            int fields = record.numberOfFields();
            IAObject first = record.getValueByPos(0);
            return ((double) ((AInt64) first).getLongValue());
        } else {
            return (double) ((AInt64) result.get(0).get(0)).getLongValue();
        }
    }

    public int numberOfFields(List<List<IAObject>> result) {
        ARecord record = (ARecord) (((IAObject) ((List<IAObject>) (result.get(0))).get(0)));
        return record.numberOfFields();
    }

    public double computeUnnestedOriginalCardinality(ILogicalOperator leafInput, int leafInputNumber, int numArrayRefs,
            int arrayRef) throws AlgebricksException {
        // Replace ALL SELECTS with TRUE, restore them after running the sampling query.
        // Add the corresponding UnnestOp just below the top; these will be removed later.
        if (leafInputNumber > 0) {
            ILogicalOperator saveInput = leafInput.getInputs().get(0).getValue();
            int size = joinEnum.unnestOpsInfo.get(leafInputNumber - 1).get(arrayRef - 1).size();
            ILogicalOperator unnestOp = joinEnum.unnestOpsInfo.get(leafInputNumber - 1).get(arrayRef - 1).get(size - 1);
            leafInput.getInputs().get(0).setValue(unnestOp);
            unnestOp.getInputs().get(0).setValue(saveInput);
        }

        // Add the corresponding UnnestOperator just below the top.
        List<ILogicalExpression> selExprs = storeSelectConditionsAndMakeThemTrue(leafInput, null);
        List<List<IAObject>> result = runSamplingQuery(optCtx, leafInput);
        restoreAllSelectConditions(leafInput, selExprs, null);
        return findPredicateCardinality(result, false);

    }

    public double findSizeVarsFromDisk(List<List<IAObject>> result, int numDiskVars) {
        ARecord record = (ARecord) (((IAObject) ((List<IAObject>) (result.get(0))).get(0)));
        // Now figure out the projected size
        double projectedSize = 0.0;
        int fields = record.numberOfFields();
        for (int j = 1; j <= numDiskVars; j++) {
            IAObject field = record.getValueByPos(j);
            double size = ((double) ((ADouble) field).getDoubleValue());
            projectedSize += size;
        }
        return projectedSize;
    }

    // Can have null returned, so this routine should only be called if at least tuple is returned by the sample
    public double findSizeVarsAfterScan(List<List<IAObject>> result, int numDiskVars) {
        ARecord record = (ARecord) (((IAObject) ((List<IAObject>) (result.get(0))).get(0)));
        // Now figure out the projected size
        double projectedSize = 0.0;
        int fields = record.numberOfFields();
        for (int j = 1 + numDiskVars; j < fields; j++) { // must skip the disk vars
            IAObject field = record.getValueByPos(j);
            double size = ((double) ((ADouble) field).getDoubleValue());
            projectedSize += size;
        }
        return projectedSize;
    }

    // This one only gets the cardinality
    protected List<List<IAObject>> runSamplingQuery(IOptimizationContext ctx, ILogicalOperator logOp)
            throws AlgebricksException {
        LOGGER.info("***running sample query***");

        IOptimizationContext newCtx = ctx.getOptimizationContextFactory().cloneOptimizationContext(ctx);

        ILogicalOperator newScanOp = OperatorManipulationUtil.bottomUpCopyOperators(logOp);

        List<Mutable<ILogicalExpression>> aggFunArgs = new ArrayList<>(1);
        aggFunArgs.add(new MutableObject<>(ConstantExpression.TRUE));
        BuiltinFunctionInfo countFn = BuiltinFunctions.getBuiltinFunctionInfo(BuiltinFunctions.COUNT);
        AggregateFunctionCallExpression aggExpr = new AggregateFunctionCallExpression(countFn, false, aggFunArgs);

        List<Mutable<ILogicalExpression>> aggExprList = new ArrayList<>(1);
        aggExprList.add(new MutableObject<>(aggExpr));

        List<LogicalVariable> aggVarList = new ArrayList<>(1);
        LogicalVariable aggVar = newCtx.newVar();
        aggVarList.add(aggVar);

        AggregateOperator newAggOp = new AggregateOperator(aggVarList, aggExprList);
        newAggOp.getInputs().add(new MutableObject<>(newScanOp));

        Mutable<ILogicalOperator> newAggOpRef = new MutableObject<>(newAggOp);

        OperatorPropertiesUtil.typeOpRec(newAggOpRef, newCtx);
        LOGGER.info("***returning from sample query***");

        String viewInPlan = new ALogicalPlanImpl(newAggOpRef).toString(); //useful when debugging
        LOGGER.trace("viewInPlan");
        LOGGER.trace(viewInPlan);
        return AnalysisUtil.runQuery(newAggOpRef, Arrays.asList(aggVar), newCtx, IRuleSetFactory.RuleSetKind.SAMPLING);
    }

    protected Index findIndex(RealLeafInput realLeafInput) throws AlgebricksException {
        ILogicalOperator parent = OperatorUtils.findDataSourceScanOperatorParent(realLeafInput.getOp());
        if (parent == null) {
            return null;
        }
        DataSourceScanOperator scanOp;
        if (parent instanceof DataSourceScanOperator) {
            scanOp = (DataSourceScanOperator) parent;
        } else {
            scanOp = (DataSourceScanOperator) parent.getInputs().get(0).getValue();
        }

        if (scanOp == null) {
            return null;
        }
        Index index = OperatorUtils.findSampleIndex(scanOp, optCtx);
        if (index == null) {
            return null;
        }
        Index.SampleIndexDetails idxDetails = (Index.SampleIndexDetails) index.getIndexDetails();
        double origDatasetCard = idxDetails.getSourceCardinality();
        double sampleCard = Math.min(idxDetails.getSampleCardinalityTarget(), origDatasetCard);
        ExceptionUtil.warnEmptySamples(sampleCard, scanOp.getSourceLocation(), optCtx);
        return index;
    }

    // creates assign [$$79] <- [{"$1": $$73, "$2": $$74, "$3": $$75, "$4": $$76, "$5": $$77, "$6": $$78}] and calls sampling query
    protected List<List<IAObject>> helperFunction(IOptimizationContext newCtx, AggregateOperator newAggOp)
            throws AlgebricksException {

        Mutable<ILogicalOperator> newAggOpRef = new MutableObject<>(newAggOp);
        OperatorPropertiesUtil.typeOpRec(newAggOpRef, newCtx); // is this really needed??

        List<MutableObject> arr = createMutableObjectArray(newAggOp.getVariables());
        AbstractFunctionCallExpression f = new ScalarFunctionCallExpression(
                FunctionUtil.getFunctionInfo(BuiltinFunctions.OPEN_RECORD_CONSTRUCTOR));
        for (int i = 0; i < arr.size(); i++) {
            f.getArguments().add(arr.get(i));
        }

        LogicalVariable newVar = newCtx.newVar();
        AssignOperator assignOp = new AssignOperator(newVar, new MutableObject<>(f));
        assignOp.getInputs().add(new MutableObject<>(newAggOp));
        ProjectOperator pOp = new ProjectOperator(newVar);
        pOp.getInputs().add(new MutableObject<>(assignOp));

        Mutable<ILogicalOperator> newpOpRef = new MutableObject<>(pOp);

        OperatorPropertiesUtil.typeOpRec(newpOpRef, newCtx);

        if (LOGGER.isTraceEnabled()) {
            String viewInPlan = new ALogicalPlanImpl(newpOpRef).toString(); //useful when debugging
            LOGGER.trace("viewInPlan");
            LOGGER.trace(viewInPlan);
        }
        LOGGER.info("*** calling sample query***");
        return AnalysisUtil.runQuery(newpOpRef, Arrays.asList(newVar), newCtx, IRuleSetFactory.RuleSetKind.SAMPLING);
    }

    // plan we need to generate in this routine.
    //  project ([$$36])                                 add here
    //    assign [$$36] <- [{"$1": $$39}]                add here
    //      aggregate [$$39] <- [agg-sql-count($$34)]    add here
    //        distinct ([$$34])                          add here
    //          project ([$$34])                         add here
    //            assign [$$34] <- [$$ar.getField("country")]      part of leaf input
    //              data-scan []<-[$$37, $$ar, $$38] <- `travel-sample`.inventory.airport
    //                empty-tuple-source

    protected List<List<IAObject>> runSamplingQueryDistinct(IOptimizationContext ctx, ILogicalOperator op,
            LogicalVariable var, Index index) throws AlgebricksException {
        return runSamplingQueryDistinct(ctx, op, new VariableReferenceExpression(var), index);
    }

    /**
     * Counts the distinct values of {@code keyExpr} in the sample of the dataset scanned by {@code op}.
     * {@code keyExpr} is evaluated by an ASSIGN inserted on top of the copied subtree, so it may be any
     * expression over the variables that subtree produces and not just a bare variable reference. When it
     * <em>is</em> a bare variable reference no ASSIGN is added, so the plan is exactly the one that was
     * built before expressions were supported.
     */
    protected List<List<IAObject>> runSamplingQueryDistinct(IOptimizationContext ctx, ILogicalOperator op,
            ILogicalExpression keyExpr, Index index) throws AlgebricksException {
        LOGGER.info("***running sample query***");

        List<LogicalVariable> keyExprVars = usedVariablesOf(keyExpr);
        if (keyExprVars.isEmpty() || !liveVariablesOf(op).containsAll(keyExprVars)) {
            // The plan built below counts the distinct values of keyExpr, so every variable it references must
            // be produced by op. If one is not, keyExpr has no type in the subtree below it and typing the
            // sampling plan would fail. Callers treat null as "no estimate available from the sample".
            LOGGER.info("***cannot sample {}: the subtree being sampled does not produce all of {}***", keyExpr,
                    keyExprVars);
            return null;
        }

        IOptimizationContext newCtx = ctx.getOptimizationContextFactory().cloneOptimizationContext(ctx);

        ILogicalOperator newLogOp = OperatorManipulationUtil.bottomUpCopyOperators(op);

        // by passing in null, all select expression will become true.
        // no need to restore them either as this is dne on a copy of the logOp.
        storeSelectConditionsAndMakeThemTrue(newLogOp, null);

        ILogicalOperator parent = OperatorUtils.findDataSourceScanOperatorParent(newLogOp);
        DataSourceScanOperator scanOp;
        if (parent instanceof DataSourceScanOperator) {
            scanOp = (DataSourceScanOperator) parent;
        } else {
            scanOp = (DataSourceScanOperator) parent.getInputs().get(0).getValue();
        }
        Index.SampleIndexDetails idxDetails = (Index.SampleIndexDetails) index.getIndexDetails();

        // replace the dataScanSourceOperator with the sampling source
        SampleDataSource sampledatasource = OperatorUtils.getSampleDataSource(scanOp, optCtx);
        DataSourceScanOperator deepCopyofScan =
                (DataSourceScanOperator) OperatorManipulationUtil.bottomUpCopyOperators(scanOp);

        if (!(parent instanceof DataSourceScanOperator)) {
            deepCopyofScan.setDataSource(sampledatasource);
            parent.getInputs().get(0).setValue(deepCopyofScan);
        } else {
            scanOp.setDataSource(sampledatasource);
        }

        // the join key may be a computed expression; evaluate it with an assign so that the distinct count
        // below is the distinct count of the key itself and not of one of the columns it is computed from.
        LogicalVariable var;
        ILogicalOperator distinctInput;
        if (keyExpr.getExpressionTag() == LogicalExpressionTag.VARIABLE) {
            var = ((VariableReferenceExpression) keyExpr).getVariableReference();
            distinctInput = newLogOp;
        } else {
            var = newCtx.newVar();
            // clone: the expression is still installed in the real join condition, which must not be touched
            AssignOperator keyAssignOp = new AssignOperator(var, new MutableObject<>(keyExpr.cloneExpression()));
            keyAssignOp.getInputs().add(new MutableObject<>(newLogOp));
            keyAssignOp.setExecutionMode(newLogOp.getExecutionMode());
            keyAssignOp.setSourceLocation(newLogOp.getSourceLocation());
            distinctInput = keyAssignOp;
        }

        AbstractLogicalExpression inputVarRef = new VariableReferenceExpression(var, newLogOp.getSourceLocation());
        // add a project operator on top of the assign (or of newLogOp when the key is already a variable)
        ProjectOperator projOp = new ProjectOperator(var);
        projOp.getInputs().add(new MutableObject<>(null)); //add an input
        projOp.getInputs().get(0).setValue(distinctInput);
        // add a distinct operator on top of the proj.
        List<Mutable<ILogicalExpression>> arguments = new ArrayList<>();
        VariableReferenceExpression e1 = new VariableReferenceExpression(var);
        arguments.add(new MutableObject<>(e1));
        DistinctOperator distOp = new DistinctOperator(arguments);
        distOp.getInputs().add(new MutableObject<>(null)); //add an input
        distOp.getInputs().get(0).setValue(projOp);
        distOp.setExecutionMode(AbstractLogicalOperator.ExecutionMode.PARTITIONED);

        // now add aggregate [$$39] <- [agg-sql-count($$34)] on top of distop
        List<Mutable<ILogicalExpression>> fields = new ArrayList<>(1);
        fields.add(new MutableObject<>(inputVarRef));

        BuiltinFunctionInfo countFn = BuiltinFunctions.getBuiltinFunctionInfo(BuiltinFunctions.SQL_COUNT);
        AggregateFunctionCallExpression aggExpr = new AggregateFunctionCallExpression(countFn, false, fields);

        List<Mutable<ILogicalExpression>> aggExprList = new ArrayList<>(1);
        aggExprList.add(new MutableObject<>(aggExpr));

        List<LogicalVariable> aggVarList = new ArrayList<>(1);
        LogicalVariable aggVar = newCtx.newVar();
        aggVarList.add(aggVar);

        AggregateOperator newAggOp = new AggregateOperator(aggVarList, aggExprList);
        newAggOp.getInputs().add(new MutableObject<>(distOp));

        // now add assign [$$36] <- [{"$1": $$39}]   on top of newAggOp; use the HelperFunction and call Sampling query
        return helperFunction(newCtx, newAggOp);
    }

    // This one gets the cardinality and also projection sizes
    protected List<List<IAObject>> runSamplingQueryProjection(IOptimizationContext ctx, ILogicalOperator logOp,
            int dataset, LogicalVariable primaryKey, ILogicalOperator diskBoundaryOp) throws AlgebricksException {
        LOGGER.info("***running projection sample query***");

        IOptimizationContext newCtx = ctx.getOptimizationContextFactory().cloneOptimizationContext(ctx);

        ILogicalOperator newScanOp = OperatorManipulationUtil.bottomUpCopyOperators(logOp);
        // Now we have to generate plans like this on top of the scanOp (logOp)
        // project ([$$79])
        // assign [$$79] <- [{"$1": $$73, "$2": $$74, "$3": $$75, "$4": $$76, "$5": $$77, "$6": $$78}]
        // aggregate [$$73, $$74, $$75, $$76, $$77, $$78] <- [agg-count(true), sql-avg($$68), sql-avg($$69), sql-avg($$70), sql-avg($$71), sql-avg($$72)]
        // assign [$$68, $$69, $$70, $$71, $$72] <- [serialized-size($$60), serialized-size($$str), serialized-size($$61), serialized-size($$65), serialized-size($$67)]

        // add the assign [$$56, ..., ] <- [encoded-size($$67), ..., ] on top of newAggOp
        List<LogicalVariable> liveVars = new ArrayList<>();
        VariableUtilities.getLiveVariables(logOp, liveVars); // all the variables in the leafInput

        // The variables coming from the disk are the live variables at diskBoundaryOp. Variables produced
        // by ASSIGNs on top of it are computed later, they do not come from the disk.
        List<LogicalVariable> vars1 = new ArrayList<>();
        VariableUtilities.getLiveVariables(diskBoundaryOp, vars1);

        if (!joinEnum.resultAndJoinVars.contains(primaryKey)) {
            vars1.remove(primaryKey);
        }

        // The variables that will flow up the tree as they appear in join expressions or in the final
        // result, including those produced by ASSIGNs on top of diskBoundaryOp.
        List<LogicalVariable> vars4 = new ArrayList<>(liveVars);
        vars4.retainAll(joinEnum.resultAndJoinVars);

        List<LogicalVariable> vars = new ArrayList<>();
        vars.addAll(vars1);
        vars.addAll(vars4); // doing a union all; duplicates must not be removed
        //vars1 is what comes out of the disk
        joinEnum.jnArray[dataset].setNumVarsFromDisk(vars1.size());
        joinEnum.jnArray[dataset].setNumVarsAfterScan(vars4.size()); // Is this used? check.

        LogicalVariable newVar;
        // array to keep track of the assigns
        List<LogicalVariable> newVars = new ArrayList<>();
        List<Mutable<ILogicalExpression>> exprs = new ArrayList<>();

        // create this assignOperator
        // assign [$$68, $$69, $$70, $$71, $$72] <- [serialized-size($$60), serialized-size($$str), serialized-size($$61), serialized-size($$65), serialized-size($$67)]
        int count = 0;
        for (LogicalVariable lv : vars) {
            count++;
            VariableReferenceExpression varRefExpr = new VariableReferenceExpression(lv);
            List<Mutable<ILogicalExpression>> vars2 = new ArrayList<>();
            vars2.add(new MutableObject<>(varRefExpr));
            ScalarFunctionCallExpression func = new ScalarFunctionCallExpression(
                    FunctionUtil.getFunctionInfo(BuiltinFunctions.SERIALIZED_SIZE), vars2);
            // the sample query sees MISSING, of 1 byte, for an external call's result
            exprs.add(new MutableObject<>(AnalysisUtil.dependsOnExternalCall(logOp, List.of(lv))
                    ? new ConstantExpression(new AsterixConstantValue(new AInt64(EXTERNAL_RESULT_SIZE))) : func));
            newVar = newCtx.newVar();
            newVars.add(newVar);
        }

        AssignOperator assignOp = new AssignOperator(newVars, exprs);
        assignOp.getInputs().add(new MutableObject<>(newScanOp));
        Mutable<ILogicalOperator> tmpRef = new MutableObject<>(assignOp);

        // aggregate [$$73, $$74, $$75, $$76, $$77, $$78] <- [agg-count(true), sql-avg($$68), sql-avg($$69), sql-avg($$70), sql-avg($$71), sql-avg($$72)]
        // add the count-agg (true) first
        List<LogicalVariable> newVars2 = new ArrayList<>();
        List<Mutable<ILogicalExpression>> aggExprList = new ArrayList<>();
        List<Mutable<ILogicalExpression>> aggFunArgs = new ArrayList<>(1);
        aggFunArgs.add(new MutableObject<>(ConstantExpression.TRUE));
        BuiltinFunctionInfo countFn = BuiltinFunctions.getBuiltinFunctionInfo(BuiltinFunctions.COUNT);
        AggregateFunctionCallExpression aggExpr = new AggregateFunctionCallExpression(countFn, false, aggFunArgs);
        aggExprList.add(new MutableObject<>(aggExpr));
        LogicalVariable aggVar = newCtx.newVar();
        newVars2.add(aggVar);

        // Now add the other aggs
        for (int i = 0; i < count; i++) {
            VariableReferenceExpression varRefExpr;
            varRefExpr = new VariableReferenceExpression(newVars.get(i));
            List<Mutable<ILogicalExpression>> vars2 = new ArrayList<>();
            vars2.add(new MutableObject<>(varRefExpr));
            BuiltinFunctionInfo avgFn = BuiltinFunctions.getBuiltinFunctionInfo(BuiltinFunctions.SQL_AVG);
            aggExpr = new AggregateFunctionCallExpression(avgFn, false, vars2);
            newVar = newCtx.newVar();

            newVars2.add(newVar);
            aggExprList.add(new MutableObject<>(aggExpr));
        }

        // add assign [$$79] <- [{"$1": $$73, "$2": $$74, "$3": $$75, "$4": $$76, "$5": $$77, "$6": $$78}]
        AggregateOperator newAggOp = new AggregateOperator(newVars2, aggExprList);
        newAggOp.getInputs().add(new MutableObject<>(assignOp));
        return helperFunction(newCtx, newAggOp);
    }

    private static List<LogicalVariable> liveVariablesOf(ILogicalOperator op) throws AlgebricksException {
        List<LogicalVariable> liveVars = new ArrayList<>();
        VariableUtilities.getLiveVariables(op, liveVars);
        return liveVars;
    }

    private static List<LogicalVariable> usedVariablesOf(ILogicalExpression expr) {
        List<LogicalVariable> usedVars = new ArrayList<>();
        expr.getUsedVariables(usedVars);
        return usedVars;
    }

    private List<MutableObject> createMutableObjectArray(List<LogicalVariable> vars) {
        List<MutableObject> arr = new ArrayList<>();
        for (int i = 0; i < vars.size(); i++) {
            LiteralExpr le = new LiteralExpr();
            StringLiteral value = new StringLiteral("$" + Integer.toString(i + 1)); // these start from 1
            le.setValue(value);
            AsterixConstantValue cValue = new AsterixConstantValue(ConstantHelper.objectFromLiteral(le.getValue()));
            ConstantExpression cExpr = new ConstantExpression(cValue);
            arr.add(new MutableObject<>(cExpr));
            arr.add(new MutableObject<>(new VariableReferenceExpression(vars.get(i))));
        }
        return arr;
    }

    public long findDistinctCardinality(ILogicalOperator grpByDistinctOp) throws AlgebricksException {
        long distinctCard = 0L;
        LogicalOperatorTag tag = grpByDistinctOp.getOperatorTag();

        // distinct cardinality supported only for GroupByOp and DistinctOp
        if (tag == LogicalOperatorTag.DISTINCT || tag == LogicalOperatorTag.GROUP) {
            if (hasClusterByBelow(grpByDistinctOp)) {
                // Not estimated: the sample query would run the whole clustering once per key over the sample,
                // and a clustering of a sample is not the clustering of the dataset.
                return distinctCard;
            }
            ILogicalOperator parent = OperatorUtils.findDataSourceScanOperatorParent(grpByDistinctOp);
            DataSourceScanOperator scanOp = (DataSourceScanOperator) parent.getInputs().get(0).getValue();
            if (scanOp == null) {
                return distinctCard; // this may happen in case of in lists
            }

            Index index = OperatorUtils.findSampleIndex(scanOp, optCtx);
            if (index == null) {
                return distinctCard;
            }

            Index.SampleIndexDetails idxDetails = (Index.SampleIndexDetails) index.getIndexDetails();
            double origDatasetCard = idxDetails.getSourceCardinality();

            byte dsType = ((DataSource) scanOp.getDataSource()).getDatasourceType();
            if (!(dsType == DataSource.Type.INTERNAL_DATASET || dsType == DataSource.Type.EXTERNAL_DATASET)) {
                return distinctCard; // Datasource must be of a dataset, not supported for other datasource types
            }
            SampleDataSource sampleDataSource = OperatorUtils.getSampleDataSource(scanOp, optCtx);

            ILogicalOperator parentOfSelectOp = findParentOfSelectOp(grpByDistinctOp);
            SelectOperator selOp = (parentOfSelectOp == null) ? null
                    : ((SelectOperator) parentOfSelectOp.getInputs().get(0).getValue());

            setTotalCardFromSample(idxDetails.getSampleCardinalityTarget()); // sample size without predicates (i.e., n)
            if (selOp != null) {
                long sampleWithPredicates = findSampleSizeWithPredicates(selOp, sampleDataSource);
                // set totalSamples to the sample size with predicates (i.e., n_f)
                setTotalCardFromSample(sampleWithPredicates);
            }
            // get the estimated distinct cardinality for the dataset (i.e., D_est or D_est_f)
            distinctCard = findEstDistinctWithPredicates(grpByDistinctOp, origDatasetCard, sampleDataSource, index);
        }
        return distinctCard;
    }

    /** Whether a CLUSTER BY sits on the path from {@code op} down to its data source. */
    private static boolean hasClusterByBelow(ILogicalOperator op) {
        while (op != null && !op.getInputs().isEmpty()) {
            if (op.getOperatorTag() == LogicalOperatorTag.CLUSTER_BY) {
                return true;
            }
            op = op.getInputs().get(0).getValue();
        }
        return false;
    }

    private long findSampleSizeWithPredicates(SelectOperator selOp, SampleDataSource sampleDataSource)
            throws AlgebricksException {
        long sampleSize = Long.MAX_VALUE;
        ILogicalOperator copyOfSelOp = OperatorManipulationUtil.bottomUpCopyOperators(selOp);
        if (setSampleDataSource(copyOfSelOp, sampleDataSource)) {
            List<List<IAObject>> result = runSamplingQuery(optCtx, copyOfSelOp);
            sampleSize = (long) findPredicateCardinality(result, false);
        }
        return sampleSize;
    }

    private long findEstDistinctWithPredicates(ILogicalOperator grpByDistinctOp, double origDatasetCardinality,
            SampleDataSource sampleDataSource, Index index) throws AlgebricksException {
        double estDistCardinalityFromSample = -1.0;
        double estDistCardinality = -1.0;

        LogicalOperatorTag tag = grpByDistinctOp.getOperatorTag();
        if (tag == LogicalOperatorTag.DISTINCT) {
            ILogicalOperator copyOfGrpByDistinctOp = OperatorManipulationUtil.bottomUpCopyOperators(grpByDistinctOp);
            if (setSampleDataSource(copyOfGrpByDistinctOp, sampleDataSource)) {
                // get distinct cardinality from the sampling source
                List<List<IAObject>> result = runSamplingQuery(optCtx, copyOfGrpByDistinctOp);
                estDistCardinalityFromSample = findPredicateCardinality(result, false);
            }
        } else if (tag == LogicalOperatorTag.GROUP) {
            ILogicalOperator copyOfGrpByDistinctOp = OperatorManipulationUtil.bottomUpCopyOperators(grpByDistinctOp);
            if (setSampleDataSource(copyOfGrpByDistinctOp, sampleDataSource)) {
                // get distinct cardinality from the sampling source
                GroupByOperator gb = (GroupByOperator) copyOfGrpByDistinctOp;
                int numFields = gb.getGroupByList().size();
                if (numFields == 1) { // This is the very simple case. So kept it.
                    List<List<IAObject>> result = runSamplingQuery(optCtx, copyOfGrpByDistinctOp);
                    estDistCardinalityFromSample = findPredicateCardinality(result, false);
                    if (estDistCardinalityFromSample != -1.0) { // estimate distinct cardinality for the dataset from the sampled cardinality
                        estDistCardinality = secondDistinctEstimator(estDistCardinalityFromSample, index);
                    }
                } else { // now create one sample query with multiple count distincts
                    // Bypass the group by operator
                    // now add aggregate [$$49, $$50] <- [agg-sql-count-distinct($$39), agg-sql-count-distinct($$44)]
                    //List<Mutable<ILogicalExpression>> fields = new ArrayList<>(1);
                    List<Pair<LogicalVariable, Mutable<ILogicalExpression>>> groupByList = gb.getGroupByList();
                    List<AggregateFunctionCallExpression> aggExprList = new ArrayList<>();
                    List<BuiltinFunctionInfo> countFn = new ArrayList<>();
                    // create a new var List [$$49, $$50]
                    List<LogicalVariable> varList = new ArrayList<>();

                    // create Mutable expressions
                    List<Mutable<ILogicalExpression>> aggExprMutableList = new ArrayList<>(1);

                    for (int i = 0; i < numFields; i++) {
                        ILogicalExpression var = groupByList.get(i).getRight().getValue();
                        Mutable<ILogicalExpression> mvar = new MutableObject<>(var);
                        List<Mutable<ILogicalExpression>> fields = new ArrayList<>();
                        fields.add(mvar);
                        countFn.add(BuiltinFunctions.getBuiltinFunctionInfo(BuiltinFunctions.SQL_COUNTN_DISTINCT));
                        aggExprList.add(new AggregateFunctionCallExpression(countFn.get(i), false, fields));
                        //aggexprList is [agg-sql-count-distinct($$39), agg-sql-count-distinct($$44)]
                        varList.add(optCtx.newVar());
                        aggExprMutableList.add(new MutableObject<>(aggExprList.get(i)));
                    }
                    AggregateOperator newAggOp = new AggregateOperator(varList, aggExprMutableList);
                    //connect newAggOp to the leafInput below bypassing the groupby
                    newAggOp.getInputs().add(new MutableObject<>(gb.getInputs().get(0).getValue()));

                    List<List<IAObject>> result = helperFunction(joinEnum.optCtx, newAggOp);
                    List<Double> sampleEstimates = extractSampleEstimates(result, numFields);
                    estDistCardinality = 1; //change
                    for (int i = 0; i < numFields; i++) {
                        estDistCardinality *= secondDistinctEstimator(sampleEstimates.get(i), index); // any checks? zero?
                    }
                    if (estDistCardinality > origDatasetCardinality) {
                        estDistCardinality = origDatasetCardinality; // obviously cannot be higher than the dataset cardinality
                    }
                }
            }
        }

        if (estDistCardinalityFromSample != -1.0) { // estimate distinct cardinality for the dataset from the sampled cardinality
            estDistCardinality = secondDistinctEstimator(estDistCardinalityFromSample, index);
        }
        estDistCardinality = Math.max(0.0, estDistCardinality);
        return Math.round(estDistCardinality);
    }

    private List<Double> extractSampleEstimates(List<List<IAObject>> result, int numFields) {
        List<Double> sampleEstimates = new ArrayList<>();
        ARecord record = (ARecord) (result.get(0)).get(0);
        for (int i = 0; i < numFields; i++) {
            IAObject obj = record.getValueByPos(i);
            double x = (double) ((AInt64) obj).getLongValue();
            sampleEstimates.add(x);
        }
        return sampleEstimates;
    }

    // Formula is d = D (1 - e^(-sampleCard/D))
    double DistinctFormula(double sampleCard, double D) {
        double a, b, c;

        a = -sampleCard / D;
        b = Math.exp(a);
        c = 1.0 - b;
        double x = D * c;
        return x;
    }

    // This estimator use the fact that the equation d = D (1 - e^n/D) is a 1-1 functions. So given d, it can find D using a
    // binary search, thus avoiding the Newton Raphson iteration which is more complex.
    private double secondDistinctEstimator(double estDistinctCardinalityFromSample, Index index)
            throws AlgebricksException {

        Index.SampleIndexDetails idxDetails = (Index.SampleIndexDetails) index.getIndexDetails();
        double origDatasetCardinality = idxDetails.getSourceCardinality();
        double sampleCard = idxDetails.getSampleCardinalityTarget();

        double D, Dmin, Dmax;

        Dmin = 1;
        Dmax = origDatasetCardinality; // initial estimate. Binary search follows
        D = estDistinctCardinalityFromSample;
        int i = 0;
        while ((Dmin < Dmax) && i < 100) { // just being very cautious to avoid infinite loops.
            i++;
            D = (Dmax + Dmin) / 2.0;
            double x = DistinctFormula(sampleCard, D);
            if (x < estDistinctCardinalityFromSample)
                Dmin = D + 1;
            else
                Dmax = D - 1;
        }
        if (D == 0.0) { // just in case!
            D = 1.0;
        }
        return D;
    }

    private boolean setSampleDataSource(ILogicalOperator op, SampleDataSource sampleDataSource) {
        ILogicalOperator parent = OperatorUtils.findDataSourceScanOperatorParent(op);
        DataSourceScanOperator scanOp = (DataSourceScanOperator) parent.getInputs().get(0).getValue();
        if (scanOp == null) {
            return false;
        }
        // replace the DataSourceScanOp with the sampling source
        scanOp.setDataSource(sampleDataSource);
        return true;
    }

    private ILogicalOperator findParentOfSelectOp(ILogicalOperator op) {
        ILogicalOperator parent = null;
        ILogicalOperator currentOp = op;
        LogicalOperatorTag tag = currentOp.getOperatorTag();

        while (tag != LogicalOperatorTag.DATASOURCESCAN) {
            if (tag == LogicalOperatorTag.SELECT) {
                return parent;
            }
            parent = currentOp;
            currentOp = currentOp.getInputs().get(0).getValue();
            tag = currentOp.getOperatorTag();
        }
        return null; // no SelectOp in the query tree
    }
}
