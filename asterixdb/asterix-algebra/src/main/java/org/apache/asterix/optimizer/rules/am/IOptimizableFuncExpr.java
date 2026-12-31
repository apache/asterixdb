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

import java.util.List;

import org.apache.asterix.om.types.IAType;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;

/**
 * Describes a function expression that is optimizable by an access method.
 * Provides convenient methods for accessing arguments (constants, variables)
 * and metadata of such a function.
 */
public interface IOptimizableFuncExpr {
    public AbstractFunctionCallExpression getFuncExpr();

    public int getNumLogicalVars();

    public int getNumConstantExpr();

    public LogicalVariable getLogicalVar(int index);

    /**
     * Sets the expression that {@link #getMatchedExprContainingVar(int)} returns.
     *
     * @param varIndex the index of the logical variable
     * @param expr the value of {@link #getExprRefContainingVar(int)}, or the last function call on the field path
     */
    public void setMatchedExprContainingVar(int varIndex, ILogicalExpression expr);

    /**
     * Returns the expression that contains a logical variable, once the variable has been matched to the operator that
     * produces it. The expression is set before the field path is resolved, so a non-null value does not mean that a
     * field was found. For example, for {@code 5 >= $x}:
     * <pre>{@code
     * Simple field: returns $x, and the field is [a]
     *   $x <- $t.getField("a")
     *
     * Nested field, resolved: returns $x, and the field is [a, b]
     *   $x <- $y.getField("b")
     *   $y <- $t.getField("a")
     *
     * Nested field, not resolved: returns $x, but no field is found because $y is not a field access
     *   $x <- $y.getField("b")
     *   $y <- object-remove($t, "c")
     * }</pre>
     * If the field path goes through a function call, such as {@code $y <- get-item($z, 0)} where $z is a field, that
     * call is returned instead of $x.
     *
     * @param varIndex the index of the logical variable
     *
     * @return the expression, or null if the variable has not been matched
     */
    public ILogicalExpression getMatchedExprContainingVar(int varIndex);

    public void setFieldName(int index, List<String> fieldName, int fieldSource);

    public List<String> getFieldName(int index);

    public int getFieldSource(int index);

    public void setFieldType(int index, IAType fieldName);

    public IAType getFieldType(int index);

    public void setOptimizableSubTree(int index, OptimizableOperatorSubTree subTree);

    public OptimizableOperatorSubTree getOperatorSubTree(int index);

    public ILogicalExpression getConstantExpr(int index);

    public int findLogicalVar(LogicalVariable var);

    public int findFieldName(List<String> fieldName);

    public void substituteVar(LogicalVariable original, LogicalVariable substitution);

    public void setPartialField(boolean partialField);

    public boolean containsPartialField();

    public void setSourceVar(int index, LogicalVariable var);

    public LogicalVariable getSourceVar(int index);

    void setConstType(int index, IAType fieldType);

    IAType getConstantType(int index);

    void setConstantExpr(int index, ILogicalExpression expr);

    ILogicalExpression[] getConstantExpressions();

    void addStepExpr(int index, AbstractFunctionCallExpression funcExpr);

    List<AbstractFunctionCallExpression> getStepsExprs(int index);

    /**
     * Returns the reference to the argument of the optimizable function that contains a logical variable. The argument
     * is the variable itself or a function call on it.
     *
     * @param varIndex the index of the logical variable, which is not the position of the argument in the function
     *
     * @return the reference to the argument, which is available whether or not the variable has been matched
     */
    Mutable<ILogicalExpression> getExprRefContainingVar(int varIndex);
}
