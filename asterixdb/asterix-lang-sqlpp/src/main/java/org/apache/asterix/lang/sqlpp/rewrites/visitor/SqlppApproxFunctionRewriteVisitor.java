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
package org.apache.asterix.lang.sqlpp.rewrites.visitor;

import java.util.ArrayList;
import java.util.List;

import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.functions.FunctionSignature;
import org.apache.asterix.lang.common.base.Expression;
import org.apache.asterix.lang.common.base.ILangExpression;
import org.apache.asterix.lang.common.expression.AbstractCallExpression;
import org.apache.asterix.lang.common.expression.CallExpr;
import org.apache.asterix.lang.sqlpp.expression.WindowExpression;
import org.apache.asterix.lang.sqlpp.util.FunctionMapUtil;
import org.apache.asterix.lang.sqlpp.visitor.base.AbstractSqlppSimpleExpressionVisitor;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;

/**
 * Rewrites {@code approx_count_distinct_theta(x)} into {@code theta-estimate(theta-sketch(x))}: a sketch aggregate
 * that builds and merges a sketch, and a scalar function that reads the estimate from the merged sketch. The same
 * goes for the window form: {@code approx_count_distinct_theta(x) OVER (...)} becomes
 * {@code theta-estimate(theta-sketch(x) OVER (...))}.
 * <p>
 * The array form {@code array_approx_count_distinct_theta(arr)} becomes
 * {@code theta-estimate(array_theta-sketch(arr))}, the core aggregate over the items of {@code arr}, just as
 * {@code array_count(arr)} is.
 * <p>
 * Likewise {@code approx_percentile(x, q)} becomes {@code kll-percentile(kll-sketch(x), q)}, and
 * {@code array_approx_percentile(arr, q)} becomes {@code kll-percentile(array_kll-sketch(arr), q)}: only {@code x}
 * goes into the sketch, and {@code q} is read once per group. So {@code q} is resolved like any expression next to
 * an aggregate: it can use a group key, a LET or WITH variable or an outer variable, but not the rows being
 * aggregated.
 * <p>
 * Runs right after function-call resolution, so every later step sees an ordinary SQL-92 or core aggregate call.
 */
public final class SqlppApproxFunctionRewriteVisitor extends AbstractSqlppSimpleExpressionVisitor {

    @Override
    public Expression visit(CallExpr callExpr, ILangExpression arg) throws CompilationException {
        super.visit(callExpr, arg);
        return rewrite(callExpr);
    }

    @Override
    public Expression visit(WindowExpression winExpr, ILangExpression arg) throws CompilationException {
        super.visit(winExpr, arg);
        return rewrite(winExpr);
    }

    private static Expression rewrite(AbstractCallExpression call) {
        FunctionSignature fs = call.getFunctionSignature();
        if (fs == null) {
            return call;
        }
        FunctionIdentifier fid = fs.createFunctionIdentifier();
        if (BuiltinFunctions.APPROX_COUNT_DISTINCT_THETA.equals(fid)) {
            return wrapSketch(call, new FunctionSignature(BuiltinFunctions.SCALAR_THETA_SKETCH),
                    BuiltinFunctions.THETA_ESTIMATE, null);
        }
        if (BuiltinFunctions.ARRAY_APPROX_COUNT_DISTINCT_THETA.equals(fid)) {
            // the core name (array_...) keeps the SQL-92 rewrites from taking it for an aggregate over a group
            return wrapSketch(call,
                    FunctionMapUtil
                            .sql92ToCoreAggregateFunction(new FunctionSignature(BuiltinFunctions.SCALAR_THETA_SKETCH)),
                    BuiltinFunctions.THETA_ESTIMATE, null);
        }
        boolean arrayPercentile = BuiltinFunctions.ARRAY_APPROX_PERCENTILE.equals(fid);
        if (arrayPercentile || BuiltinFunctions.APPROX_PERCENTILE.equals(fid)) {
            Expression percentile = call.getExprList().get(1);
            List<Expression> sketchArgs = new ArrayList<>(1);
            sketchArgs.add(call.getExprList().get(0));
            call.setExprList(sketchArgs);
            FunctionSignature sketch = new FunctionSignature(BuiltinFunctions.SCALAR_KLL_SKETCH);
            return wrapSketch(call, arrayPercentile ? FunctionMapUtil.sql92ToCoreAggregateFunction(sketch) : sketch,
                    arrayPercentile ? BuiltinFunctions.ARRAY_KLL_PERCENTILE : BuiltinFunctions.KLL_PERCENTILE,
                    percentile);
        }
        return call;
    }

    /**
     * Turns {@code call} into the sketch aggregate {@code sketchFunction} and returns {@code readFunction(call)}, or
     * {@code readFunction(call, extraArg)} when {@code extraArg} is not {@code null}. Reusing {@code call} keeps its
     * FILTER and, for a window call, its OVER clause on the sketch aggregate.
     */
    private static Expression wrapSketch(AbstractCallExpression call, FunctionSignature sketchFunction,
            FunctionIdentifier readFunction, Expression extraArg) {
        call.setFunctionSignature(sketchFunction);
        List<Expression> readArgs = new ArrayList<>(2);
        readArgs.add(call);
        if (extraArg != null) {
            readArgs.add(extraArg);
        }
        CallExpr readCall = new CallExpr(new FunctionSignature(readFunction), readArgs);
        readCall.setSourceLocation(call.getSourceLocation());
        return readCall;
    }
}
