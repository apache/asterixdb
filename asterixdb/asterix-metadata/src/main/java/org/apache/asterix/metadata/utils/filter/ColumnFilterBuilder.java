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
package org.apache.asterix.metadata.utils.filter;

import static org.apache.asterix.metadata.utils.PushdownUtil.isAnd;
import static org.apache.asterix.metadata.utils.PushdownUtil.isCompare;
import static org.apache.asterix.metadata.utils.PushdownUtil.isConstant;
import static org.apache.asterix.metadata.utils.PushdownUtil.isOr;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

import org.apache.asterix.column.filter.NoOpColumnFilterEvaluatorFactory;
import org.apache.asterix.column.filter.iterable.IColumnIterableFilterEvaluatorFactory;
import org.apache.asterix.column.filter.iterable.accessor.ColumnFilterValueAccessorEvaluatorFactory;
import org.apache.asterix.column.filter.iterable.evaluator.ColumnIterableFilterEvaluatorFactory;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.runtime.projection.ColumnDatasetProjectionFiltrationInfo;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.IVariableTypeEnvironment;
import org.apache.hyracks.algebricks.core.jobgen.impl.JobGenContext;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;

public class ColumnFilterBuilder extends AbstractFilterBuilder {
    /**
     * By identity: an equal path expression may also appear where an array or an object matters, e.g.
     * {@code a = 5 OR string_join(a, ",") = "x,y"}.
     */
    private final Set<ILogicalExpression> safeOnNestedValues = Collections.newSetFromMap(new IdentityHashMap<>());

    public ColumnFilterBuilder(ColumnDatasetProjectionFiltrationInfo projectionFiltrationInfo, JobGenContext context,
            IVariableTypeEnvironment typeEnv) {
        super(projectionFiltrationInfo.getFilterPaths(), projectionFiltrationInfo.getFilterExpression(), context,
                typeEnv);
    }

    public IColumnIterableFilterEvaluatorFactory build() throws AlgebricksException {
        if (filterExpression == null || filterPaths.isEmpty()) {
            return NoOpColumnFilterEvaluatorFactory.INSTANCE;
        }
        collectSafeOnNestedValues(filterExpression);
        // Each conjunct of a top-level AND is evaluated alone, so that a component can drop the ones it cannot filter.
        List<Mutable<ILogicalExpression>> conjuncts = new ArrayList<>();
        if (!filterExpression.splitIntoConjuncts(conjuncts)) {
            conjuncts.add(new MutableObject<>(filterExpression));
        }
        IScalarEvaluatorFactory[] conjunctFactories = new IScalarEvaluatorFactory[conjuncts.size()];
        for (int i = 0; i < conjunctFactories.length; i++) {
            conjunctFactories[i] = createEvaluator(conjuncts.get(i).getValue());
            if (conjunctFactories[i] == null) {
                return NoOpColumnFilterEvaluatorFactory.INSTANCE;
            }
        }
        return new ColumnIterableFilterEvaluatorFactory(conjunctFactories);
    }

    @Override
    protected IScalarEvaluatorFactory createValueAccessor(ILogicalExpression expression) {
        ARecordType path = filterPaths.get(expression);
        return new ColumnFilterValueAccessorEvaluatorFactory(path, safeOnNestedValues.contains(expression));
    }

    /**
     * Collects the operands of the comparisons an array or an object can never satisfy, and whose failure can never be
     * what satisfies the filter. Pushed constants are never nested, so {@code =} is FALSE and an ordering comparison is
     * NULL for an array or an object, and neither makes an AND or an OR TRUE. Anything else might match on it:
     * {@code a != 5}, {@code NOT (a = 5)} and {@code if_null(a > 5, true)} are all TRUE for an array.
     */
    private void collectSafeOnNestedValues(ILogicalExpression expression) {
        if (expression.getExpressionTag() != LogicalExpressionTag.FUNCTION_CALL) {
            return;
        }
        AbstractFunctionCallExpression funcExpr = (AbstractFunctionCallExpression) expression;
        List<Mutable<ILogicalExpression>> args = funcExpr.getArguments();
        if (isAnd(funcExpr) || isOr(funcExpr)) {
            for (Mutable<ILogicalExpression> arg : args) {
                collectSafeOnNestedValues(arg.getValue());
            }
        } else if (isCompare(funcExpr)) {
            ILogicalExpression left = args.get(0).getValue();
            ILogicalExpression right = args.get(1).getValue();
            if (isConstant(right)) {
                safeOnNestedValues.add(left);
            } else if (isConstant(left)) {
                safeOnNestedValues.add(right);
            }
        }
    }
}
