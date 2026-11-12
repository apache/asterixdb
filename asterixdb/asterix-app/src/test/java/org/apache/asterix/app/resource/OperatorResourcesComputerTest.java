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

import static org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator.ExecutionMode.PARTITIONED;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.asterix.common.config.CompilerProperties;
import org.apache.asterix.common.config.OptimizationConfUtil;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.expressions.AggregateFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.ConstantExpression;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AggregateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.GroupByOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.NestedTupleSourceOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.PreclusteredGroupByPOperator;
import org.apache.hyracks.algebricks.core.algebra.plan.ALogicalPlanImpl;
import org.apache.hyracks.algebricks.core.rewriter.base.PhysicalOptimizationConfig;
import org.junit.Assert;
import org.junit.Test;

public class OperatorResourcesComputerTest {

    private static final int FRAME_SIZE = 32768;
    private static final int PARALLELISM = 10;

    @Test
    public void sketchInGroupByReservesMemoryForTheQueryK() throws Exception {
        PhysicalOptimizationConfig queryConfig = new PhysicalOptimizationConfig();
        queryConfig.setExtensionProperty(CompilerProperties.COMPILER_SKETCH_THETA_K_KEY, "8192");
        OperatorResourcesComputer computer = new OperatorResourcesComputer(PARALLELISM, FRAME_SIZE, null, queryConfig);

        long withoutSketch = computer.getOperatorRequiredMemory(groupBy(null, queryConfig));
        long withSketch = computer.getOperatorRequiredMemory(groupBy(BuiltinFunctions.SQL_THETA_SKETCH, queryConfig));

        Assert.assertEquals(OptimizationConfUtil.getThetaSketchMemorySize(8192) * PARALLELISM,
                withSketch - withoutSketch);
    }

    @Test
    public void kllSketchInGroupByReservesMemoryForTheQueryK() throws Exception {
        PhysicalOptimizationConfig queryConfig = new PhysicalOptimizationConfig();
        queryConfig.setExtensionProperty(CompilerProperties.COMPILER_SKETCH_KLL_K_KEY, "1000");
        OperatorResourcesComputer computer = new OperatorResourcesComputer(PARALLELISM, FRAME_SIZE, null, queryConfig);

        long withoutSketch = computer.getOperatorRequiredMemory(groupBy(null, queryConfig));
        long withSketch = computer.getOperatorRequiredMemory(groupBy(BuiltinFunctions.SQL_KLL_SKETCH, queryConfig));

        Assert.assertEquals(OptimizationConfUtil.getKllSketchMemorySize(1000) * PARALLELISM,
                withSketch - withoutSketch);
    }

    private static GroupByOperator groupBy(FunctionIdentifier sketch, PhysicalOptimizationConfig config)
            throws Exception {
        GroupByOperator groupBy = new GroupByOperator();
        groupBy.setExecutionMode(PARTITIONED);
        PreclusteredGroupByPOperator physOp = new PreclusteredGroupByPOperator(Collections.emptyList(), true);
        groupBy.setPhysicalOperator(physOp);
        physOp.createLocalMemoryRequirements(groupBy, config);

        List<LogicalVariable> vars = new ArrayList<>();
        List<Mutable<ILogicalExpression>> aggs = new ArrayList<>();
        if (sketch != null) {
            List<Mutable<ILogicalExpression>> args = new ArrayList<>();
            args.add(new MutableObject<>(ConstantExpression.TRUE));
            aggs.add(new MutableObject<>(
                    new AggregateFunctionCallExpression(BuiltinFunctions.getBuiltinFunctionInfo(sketch), false, args)));
            vars.add(new LogicalVariable(1));
        }
        AggregateOperator agg = new AggregateOperator(vars, aggs);
        agg.getInputs().add(new MutableObject<>(new NestedTupleSourceOperator(new MutableObject<>(groupBy))));
        groupBy.getNestedPlans().add(new ALogicalPlanImpl(new MutableObject<>(agg)));
        return groupBy;
    }
}
