/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.asterix.app.resource;

import org.apache.asterix.common.config.CompilerProperties;
import org.apache.asterix.common.config.OptimizationConfUtil;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalPlan;
import org.apache.hyracks.algebricks.core.algebra.base.IPhysicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.base.PhysicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractOperatorWithNestedPlans;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ExchangeOperator;
import org.apache.hyracks.algebricks.core.algebra.properties.LocalMemoryRequirements;
import org.apache.hyracks.algebricks.core.algebra.visitors.ILogicalExpressionReferenceTransform;
import org.apache.hyracks.algebricks.core.rewriter.base.PhysicalOptimizationConfig;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class OperatorResourcesComputer {

    private static final Logger LOGGER = LogManager.getLogger();
    public static final int MIN_OPERATOR_CORES = 1;
    private static final long MAX_BUFFER_PER_CONNECTION = 1L;

    private final int numComputationPartitions;
    private final long frameSize;
    private final ExpressionMemoryComputer exprMemoryComputer;
    private final CompilerProperties compilerProperties;
    private final PhysicalOptimizationConfig physicalOptimizationConfig;

    public OperatorResourcesComputer(int numComputationPartitions, long frameSize,
            CompilerProperties compilerProperties, PhysicalOptimizationConfig physicalOptimizationConfig) {
        this.numComputationPartitions = numComputationPartitions;
        this.frameSize = frameSize;
        this.exprMemoryComputer = new ExpressionMemoryComputer();
        this.compilerProperties = compilerProperties;
        this.physicalOptimizationConfig = physicalOptimizationConfig;
    }

    public int getOperatorRequiredCores(ILogicalOperator operator) {
        if (operator.getExecutionMode() == AbstractLogicalOperator.ExecutionMode.PARTITIONED
                || operator.getExecutionMode() == AbstractLogicalOperator.ExecutionMode.LOCAL) {
            return numComputationPartitions;
        }
        return MIN_OPERATOR_CORES;
    }

    public long getOperatorRequiredMemory(ILogicalOperator operator) {
        if (operator.getOperatorTag() == LogicalOperatorTag.EXCHANGE) {
            return getExchangeRequiredMemory((ExchangeOperator) operator);
        } else {
            IPhysicalOperator physOp = ((AbstractLogicalOperator) operator).getPhysicalOperator();
            return getOperatorRequiredMemory(operator.getExecutionMode(), physOp.getLocalMemoryRequirements())
                    + getOperatorExpressionsRequiredMemory(operator);
        }
    }

    private long getOperatorExpressionsRequiredMemory(ILogicalOperator operator) {
        exprMemoryComputer.reset(operator);
        try {
            operator.acceptExpressionTransform(exprMemoryComputer);
            if (operator instanceof AbstractOperatorWithNestedPlans) {
                // a sketch in a group-by or window holds its hash table outside the operator's own memory budget
                for (ILogicalPlan nestedPlan : ((AbstractOperatorWithNestedPlans) operator).getNestedPlans()) {
                    for (Mutable<ILogicalOperator> root : nestedPlan.getRoots()) {
                        root.getValue().acceptExpressionTransform(exprMemoryComputer::transformSketch);
                    }
                }
            }
        } catch (Throwable e) {
            // ignore
            LOGGER.warn("encountered error while computing operator expressions required memory", e);
        }
        return exprMemoryComputer.requiredMemory;
    }

    private long getOperatorRequiredMemory(AbstractLogicalOperator.ExecutionMode opExecMode, long memorySize) {
        if (opExecMode == AbstractLogicalOperator.ExecutionMode.PARTITIONED
                || opExecMode == AbstractLogicalOperator.ExecutionMode.LOCAL) {
            return memorySize * numComputationPartitions;
        }
        return memorySize;
    }

    private long getOperatorRequiredMemory(AbstractLogicalOperator.ExecutionMode opExecMode,
            LocalMemoryRequirements memoryReqs) {
        return getOperatorRequiredMemory(opExecMode, memoryReqs.getMemoryBudgetInBytes(frameSize));
    }

    private long getExchangeRequiredMemory(ExchangeOperator op) {
        final IPhysicalOperator physicalOperator = op.getPhysicalOperator();
        final PhysicalOperatorTag physicalOperatorTag = physicalOperator.getOperatorTag();
        if (physicalOperatorTag == PhysicalOperatorTag.ONE_TO_ONE_EXCHANGE
                || physicalOperatorTag == PhysicalOperatorTag.SORT_MERGE_EXCHANGE) {
            return getOperatorRequiredMemory(op.getExecutionMode(), frameSize);
        }
        return 2L * MAX_BUFFER_PER_CONNECTION * numComputationPartitions * numComputationPartitions * frameSize;
    }

    class ExpressionMemoryComputer implements ILogicalExpressionReferenceTransform {

        private long requiredMemory;
        private ILogicalOperator operator;

        public ExpressionMemoryComputer() {
        }

        @Override
        public boolean transform(Mutable<ILogicalExpression> expression) throws AlgebricksException {
            ILogicalExpression expr = expression.getValue();
            if (expr.getExpressionTag() == LogicalExpressionTag.FUNCTION_CALL) {
                AbstractFunctionCallExpression funExpr = (AbstractFunctionCallExpression) expr;
                if (funExpr.getKind() == AbstractFunctionCallExpression.FunctionKind.AGGREGATE) {
                    if (isMedian(funExpr.getFunctionIdentifier()) || isQuantileExact(funExpr.getFunctionIdentifier())) {
                        requiredMemory +=
                                (compilerProperties.getSortMemorySize() * numCompute(operator.getExecutionMode()));
                    } else if (isSketch(funExpr.getFunctionIdentifier())) {
                        requiredMemory += getSketchMemorySize(funExpr.getFunctionIdentifier())
                                * numCompute(operator.getExecutionMode());
                    }
                }
            }
            return false;
        }

        // for a nested plan, where only sketches are counted
        private boolean transformSketch(Mutable<ILogicalExpression> expression) throws AlgebricksException {
            ILogicalExpression expr = expression.getValue();
            return expr.getExpressionTag() == LogicalExpressionTag.FUNCTION_CALL
                    && isSketch(((AbstractFunctionCallExpression) expr).getFunctionIdentifier())
                    && transform(expression);
        }

        private long getSketchMemorySize(FunctionIdentifier funId) {
            return isKllSketch(funId) ? OptimizationConfUtil.getKllSketchMemorySize(getKllSketchK())
                    : OptimizationConfUtil.getThetaSketchMemorySize(getThetaSketchK());
        }

        private int getThetaSketchK() {
            Object k = physicalOptimizationConfig == null ? null
                    : physicalOptimizationConfig.getExtensionProperty(CompilerProperties.COMPILER_SKETCH_THETA_K_KEY);
            // parsed only here, so that a K the query sets is read only when the query builds a sketch
            return k == null ? compilerProperties.getSketchThetaK()
                    : (Integer) CompilerProperties.Option.COMPILER_SKETCH_THETA_K.type().parse(k.toString());
        }

        private int getKllSketchK() {
            Object k = physicalOptimizationConfig == null ? null
                    : physicalOptimizationConfig.getExtensionProperty(CompilerProperties.COMPILER_SKETCH_KLL_K_KEY);
            return k == null ? compilerProperties.getSketchKllK()
                    : (Integer) CompilerProperties.Option.COMPILER_SKETCH_KLL_K.type().parse(k.toString());
        }

        private int numCompute(AbstractLogicalOperator.ExecutionMode executionMode) {
            return (executionMode == AbstractLogicalOperator.ExecutionMode.PARTITIONED
                    || executionMode == AbstractLogicalOperator.ExecutionMode.LOCAL) ? numComputationPartitions : 1;
        }

        private boolean isMedian(FunctionIdentifier funId) {
            return BuiltinFunctions.LOCAL_SQL_MEDIAN.equals(funId) || BuiltinFunctions.SQL_MEDIAN.equals(funId);
        }

        private boolean isSketch(FunctionIdentifier funId) {
            return BuiltinFunctions.isSketchAggregateFunction(funId);
        }

        private boolean isKllSketch(FunctionIdentifier funId) {
            return BuiltinFunctions.SQL_KLL_SKETCH.equals(funId)
                    || BuiltinFunctions.GLOBAL_SQL_KLL_SKETCH.equals(funId);
        }

        private boolean isQuantileExact(FunctionIdentifier funId) {
            return BuiltinFunctions.LOCAL_SQL_QUANTILE_EXACT.equals(funId)
                    || BuiltinFunctions.SQL_QUANTILE_EXACT.equals(funId);
        }

        public void reset(ILogicalOperator op) {
            requiredMemory = 0;
            operator = op;
        }
    }
}
