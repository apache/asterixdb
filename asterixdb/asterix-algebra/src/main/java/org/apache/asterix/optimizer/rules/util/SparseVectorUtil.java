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
package org.apache.asterix.optimizer.rules.util;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.asterix.om.base.ADouble;
import org.apache.asterix.om.base.AInt64;
import org.apache.asterix.om.base.AOrderedList;
import org.apache.asterix.om.base.ARecord;
import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.om.constants.AsterixConstantValue;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.hierachy.ATypeHierarchy;
import org.apache.asterix.om.types.hierachy.ATypeHierarchy.Domain;
import org.apache.asterix.om.utils.ConstantExpressionUtil;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.ConstantExpression;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.api.exceptions.HyracksDataException;

public final class SparseVectorUtil {

    private static final String INDICES = "indices";
    private static final String VALUES = "values";

    private SparseVectorUtil() {
    }

    public static boolean hasNonNegativeConstantWeights(ILogicalExpression queryVector) throws AlgebricksException {
        List<IAObject> weights = getQueryVectorList(queryVector, VALUES);
        if (weights == null) {
            return false;
        }
        for (IAObject weight : weights) {
            if (weight == null || ATypeHierarchy.getTypeDomain(weight.getType().getTypeTag()) != Domain.NUMERIC
                    || !(convert(weight, ATypeTag.DOUBLE) instanceof ADouble d && d.getDoubleValue() >= 0)) {
                return false;
            }
        }
        return true;
    }

    /**
     * @param queryVector a query vector that passes {@link #hasNonNegativeConstantWeights}
     * @return the number of distinct dimensions, or of weights if a dimension is not a constant
     */
    public static int countDimensions(ILogicalExpression queryVector) throws AlgebricksException {
        int numItems = getQueryVectorList(queryVector, VALUES).size();
        List<IAObject> indices = getQueryVectorList(queryVector, INDICES);
        if (indices == null) {
            return numItems;
        }
        Set<Long> dimensions = new HashSet<>();
        for (IAObject index : indices) {
            if (index == null || !isIntegerTag(index.getType().getTypeTag())) {
                return numItems;
            }
            dimensions.add(((AInt64) convert(index, ATypeTag.BIGINT)).getLongValue());
        }
        return dimensions.size();
    }

    private static boolean isIntegerTag(ATypeTag tag) {
        return tag == ATypeTag.TINYINT || tag == ATypeTag.SMALLINT || tag == ATypeTag.INTEGER || tag == ATypeTag.BIGINT;
    }

    private static IAObject convert(IAObject value, ATypeTag targetTag) throws AlgebricksException {
        try {
            return ATypeHierarchy.convertNumericTypeObject(value, targetTag);
        } catch (HyracksDataException e) {
            throw new AlgebricksException(e);
        }
    }

    /** @return the items of the list, with null for a non-constant item, or null if there is no such list */
    private static List<IAObject> getQueryVectorList(ILogicalExpression expr, String fieldName) {
        if (expr.getExpressionTag() == LogicalExpressionTag.CONSTANT) {
            IAObject val = ((AsterixConstantValue) ((ConstantExpression) expr).getValue()).getObject();
            if (val instanceof ARecord sparseVector) {
                int pos = sparseVector.getType().getFieldIndex(fieldName);
                return pos < 0 ? null : getListItems(sparseVector.getValueByPos(pos));
            }
            return null;
        }
        if (expr.getExpressionTag() != LogicalExpressionTag.FUNCTION_CALL || !((AbstractFunctionCallExpression) expr)
                .getFunctionIdentifier().equals(BuiltinFunctions.OPEN_RECORD_CONSTRUCTOR)) {
            return null;
        }
        List<Mutable<ILogicalExpression>> args = ((AbstractFunctionCallExpression) expr).getArguments();
        for (int i = 0; i < args.size(); i += 2) {
            if (!fieldName.equals(ConstantExpressionUtil.getStringConstant(args.get(i).get()))) {
                continue;
            }
            ILogicalExpression listExpr = args.get(i + 1).get();
            if (listExpr.getExpressionTag() == LogicalExpressionTag.CONSTANT) {
                return getListItems(((AsterixConstantValue) ((ConstantExpression) listExpr).getValue()).getObject());
            }
            if (listExpr.getExpressionTag() == LogicalExpressionTag.FUNCTION_CALL) {
                FunctionIdentifier fid = ((AbstractFunctionCallExpression) listExpr).getFunctionIdentifier();
                if (fid.equals(BuiltinFunctions.ORDERED_LIST_CONSTRUCTOR)
                        || fid.equals(BuiltinFunctions.UNORDERED_LIST_CONSTRUCTOR)) {
                    List<IAObject> items = new ArrayList<>();
                    for (Mutable<ILogicalExpression> item : ((AbstractFunctionCallExpression) listExpr)
                            .getArguments()) {
                        items.add(item.get().getExpressionTag() == LogicalExpressionTag.CONSTANT
                                ? ((AsterixConstantValue) ((ConstantExpression) item.get()).getValue())
                                        .getObject()
                                : null);
                    }
                    return items;
                }
            }
            return null;
        }
        return null;
    }

    private static List<IAObject> getListItems(IAObject list) {
        if (!(list instanceof AOrderedList orderedList)) {
            return null;
        }
        List<IAObject> items = new ArrayList<>(orderedList.size());
        for (int i = 0; i < orderedList.size(); i++) {
            items.add(orderedList.getItem(i));
        }
        return items;
    }
}
