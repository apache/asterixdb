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

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.functions.FunctionSignature;
import org.apache.asterix.lang.common.base.Expression;
import org.apache.asterix.lang.common.base.ILangExpression;
import org.apache.asterix.lang.common.base.Literal;
import org.apache.asterix.lang.common.expression.AbstractCallExpression;
import org.apache.asterix.lang.common.expression.CallExpr;
import org.apache.asterix.lang.common.expression.LiteralExpr;
import org.apache.asterix.lang.common.expression.UnaryExpr;
import org.apache.asterix.lang.common.struct.UnaryExprType;
import org.apache.asterix.lang.common.util.ExpressionUtils;
import org.apache.asterix.lang.sqlpp.expression.WindowExpression;
import org.apache.asterix.lang.sqlpp.util.FunctionMapUtil;
import org.apache.asterix.lang.sqlpp.visitor.base.AbstractSqlppSimpleExpressionVisitor;
import org.apache.asterix.om.exceptions.ExceptionUtil;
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
 * {@code quantile_exact(x, level)} and {@code array_quantile_exact(arr, level)} are not rewritten here; only a literal
 * {@code level} is checked, for the same reason as a literal {@code q}.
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

    private static Expression rewrite(AbstractCallExpression call) throws CompilationException {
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
            checkLiteralPercentile(call, fid, percentile, false);
            List<Expression> sketchArgs = new ArrayList<>(1);
            sketchArgs.add(call.getExprList().get(0));
            call.setExprList(sketchArgs);
            FunctionSignature sketch = new FunctionSignature(BuiltinFunctions.SCALAR_KLL_SKETCH);
            return wrapSketch(call, arrayPercentile ? FunctionMapUtil.sql92ToCoreAggregateFunction(sketch) : sketch,
                    arrayPercentile ? BuiltinFunctions.ARRAY_KLL_PERCENTILE : BuiltinFunctions.KLL_PERCENTILE,
                    percentile);
        }
        if (BuiltinFunctions.SCALAR_QUANTILE_EXACT.equals(fid) || BuiltinFunctions.SCALAR_SQL_QUANTILE_EXACT
                .equals(FunctionMapUtil.findInternalCoreAggregateFunction(fs))) {
            checkLiteralPercentile(call, fid, call.getExprList().get(1), true);
        }
        return call;
    }

    /**
     * Fails when {@code q} is a number written in the query, such as {@code 1.5} or {@code -0.1}, outside 0 to 1.
     * The same check runs again when the query is compiled, where it also covers constant expressions and statement
     * parameters; it is repeated here because CREATE VIEW and CREATE FUNCTION only rewrite their body and never
     * compile it, so a stored view or function would otherwise be accepted and fail every query that uses it. The
     * range is that of {@code KllSketchUtil.isValidPercentile}, in asterix-sketch, which this module cannot see.
     *
     * @param numberRequired whether a literal that is not a number fails too, rather than being left to the runtime
     */
    private static void checkLiteralPercentile(AbstractCallExpression call, FunctionIdentifier fid, Expression q,
            boolean numberRequired) throws CompilationException {
        // a sign is parsed as a unary expression over the literal, so -0.5 arrives as NEGATIVE(0.5)
        UnaryExprType sign = null;
        if (q.getKind() == Expression.Kind.UNARY_EXPRESSION) {
            sign = ((UnaryExpr) q).getExprType();
            q = ((UnaryExpr) q).getExpr();
        }
        if (q.getKind() != Expression.Kind.LITERAL_EXPRESSION
                || (sign != null && sign != UnaryExprType.NEGATIVE && sign != UnaryExprType.POSITIVE)) {
            return;
        }
        Literal literal = ((LiteralExpr) q).getValue();
        switch (literal.getLiteralType()) {
            case DOUBLE:
            case FLOAT:
            case LONG:
            case INTEGER:
                break;
            default:
                if (numberRequired) {
                    throw percentileOutOfRange(call, fid, literal.getStringValue());
                }
                return;
        }
        double value = ExpressionUtils
                .getDoubleValue(sign == UnaryExprType.NEGATIVE ? ExpressionUtils.reverseSign(literal) : literal);
        if (!(value >= 0 && value <= 1)) {
            throw percentileOutOfRange(call, fid, value);
        }
    }

    private static CompilationException percentileOutOfRange(AbstractCallExpression call, FunctionIdentifier fid,
            Serializable received) {
        return new CompilationException(ErrorCode.VALUE_OUT_OF_RANGE, call.getSourceLocation(),
                fid.getName().replace('-', '_'), ExceptionUtil.indexToPosition(1), 0, 1, received);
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
