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
package org.apache.asterix.external.input.filter;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.asterix.common.external.IExternalFilterEvaluator;
import org.apache.asterix.common.external.IExternalFilterEvaluatorFactory;
import org.apache.asterix.external.input.filter.embedder.IExternalFilterValueEmbedder;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.hyracks.api.application.IServiceContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.iceberg.expressions.Expression;

public class IcebergTableFilterEvaluatorFactory implements IExternalFilterEvaluatorFactory {
    private static final long serialVersionUID = 1L;
    private final Expression filterExpression;
    /**
     * The unjoined path segments behind each reference name in {@link #filterExpression}, e.g.
     * {@code "v.a.b" -> ["v", "a", "b"]}. Carried alongside the expression because the reference name itself is
     * dot-joined and that join is lossy: a field literally named {@code "a.b"} and a nested {@code a -> b} produce the
     * same string. A variant sub-field predicate can only be rewritten safely with these. An entry mapped to an EMPTY
     * list means two different paths collided on one name in this query, so neither can be resolved.
     */
    private final Map<String, List<String>> filterPathSegments;

    /** A literal of the datetime type: reaches Iceberg as microseconds since the epoch, a {@code long}. */
    public static final String DATETIME = "DATETIME";
    /** A literal of the date type: reaches Iceberg as days since the epoch, an {@code int}. */
    public static final String DATE = "DATE";
    /** A literal of the time type: reaches Iceberg as microseconds since midnight, a {@code long}. */
    public static final String TIME = "TIME";
    /** Any other literal type. */
    public static final String OTHER = "OTHER";
    /** The name was compared with literals of more than one kind in this query. */
    public static final String AMBIGUOUS = "AMBIGUOUS";

    /**
     * Reference name -> the kind of literal it is compared with ({@link #DATETIME}, {@link #DATE}, {@link #TIME},
     * {@link #OTHER} or {@link #AMBIGUOUS}). Carried because the filter builder converts a temporal literal to a plain
     * number, so {@code v.ts > datetime(..)} arrives as {@code v.ts > <long>}; a variant sub-field predicate can only
     * be compared with temporal bounds when this says the number was a timestamp, date or time.
     */
    private final Map<String, String> literalKinds;

    public IcebergTableFilterEvaluatorFactory(Expression expression) {
        this(expression, Collections.emptyMap(), Collections.emptyMap());
    }

    public IcebergTableFilterEvaluatorFactory(Expression expression, Map<String, List<String>> filterPathSegments) {
        this(expression, filterPathSegments, Collections.emptyMap());
    }

    public IcebergTableFilterEvaluatorFactory(Expression expression, Map<String, List<String>> filterPathSegments,
            Map<String, String> literalKinds) {
        this.filterExpression = expression;
        this.filterPathSegments = filterPathSegments;
        this.literalKinds = literalKinds;
    }

    /** @return the kind a literal of type {@code literalTag} is recorded as; {@code null} is {@link #OTHER} */
    public static String literalKind(ATypeTag literalTag) {
        if (literalTag == null) {
            return OTHER;
        }
        switch (literalTag) {
            case DATETIME:
                return DATETIME;
            case DATE:
                return DATE;
            case TIME:
                return TIME;
            default:
                return OTHER;
        }
    }

    @Override
    public IExternalFilterEvaluator create(IServiceContext serviceContext, IWarningCollector warningCollector)
            throws HyracksDataException {
        return null;
    }

    @SuppressWarnings("unchecked")
    @Override
    public IExternalFilterValueEmbedder createValueEmbedder(IWarningCollector warningCollector) {
        return NoOpFilterValueEmbedder.INSTANCE;
    }

    public Expression getFilterExpression() {
        return filterExpression;
    }

    /** @see #filterPathSegments */
    public Map<String, List<String>> getFilterPathSegments() {
        return filterPathSegments;
    }

    /** @see #literalKinds */
    public Map<String, String> getLiteralKinds() {
        return literalKinds;
    }
}
