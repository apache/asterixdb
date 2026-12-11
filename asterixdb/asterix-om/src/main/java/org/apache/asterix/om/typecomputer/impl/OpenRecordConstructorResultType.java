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

package org.apache.asterix.om.typecomputer.impl;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.asterix.common.annotations.RecordFieldOrderAnnotation;
import org.apache.asterix.common.annotations.isTransformRecordAnnotation;
import org.apache.asterix.common.config.CompilerProperties;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.om.typecomputer.base.IResultTypeComputer;
import org.apache.asterix.om.typecomputer.base.TypeCastUtils;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.AUnionType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.types.TypeHelper;
import org.apache.asterix.om.utils.ConstantExpressionUtil;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.IVariableTypeEnvironment;
import org.apache.hyracks.algebricks.core.algebra.metadata.IMetadataProvider;
import org.apache.hyracks.algebricks.core.config.AlgebricksConfig;
import org.apache.hyracks.util.LogRedactionUtil;

public class OpenRecordConstructorResultType implements IResultTypeComputer {

    public static final OpenRecordConstructorResultType INSTANCE = new OpenRecordConstructorResultType();

    @Override
    public IAType computeType(ILogicalExpression expression, IVariableTypeEnvironment env,
            IMetadataProvider<?, ?> metadataProvider) throws AlgebricksException {
        AbstractFunctionCallExpression f = (AbstractFunctionCallExpression) expression;

        /*
         * if type has been top-down propagated, use the enforced type
         */
        ARecordType type = (ARecordType) TypeCastUtils.getRequiredType(f);
        if (type != null) {
            return type;
        }
        return computeType(f, getFieldValueTypes(f, env), metadataProvider);
    }

    /**
     * @param f
     *            a record constructor
     * @param env
     *            the type environment of the constructor
     * @return the static types of its field values, in field order
     */
    public static IAType[] getFieldValueTypes(AbstractFunctionCallExpression f, IVariableTypeEnvironment env)
            throws AlgebricksException {
        List<Mutable<ILogicalExpression>> args = f.getArguments();
        IAType[] types = new IAType[args.size() / 2];
        for (int i = 0; i < types.length; i++) {
            types[i] = (IAType) env.getType(args.get(2 * i + 1).getValue());
        }
        return types;
    }

    /**
     * Computes the type of a record constructor that has no required type.
     *
     * @param f
     *            the record constructor
     * @param fieldValueTypes
     *            the static types of its field values, as {@link #getFieldValueTypes} returns them
     * @param metadataProvider
     *            the metadata provider, which may be null, whose configuration says whether fields are ordered
     * @return the type of the records it constructs
     */
    public ARecordType computeType(AbstractFunctionCallExpression f, IAType[] fieldValueTypes,
            IMetadataProvider<?, ?> metadataProvider) throws AlgebricksException {
        boolean orderFields = AlgebricksConfig.ORDERED_FIELDS;
        if (metadataProvider != null) {
            Map<String, Object> config = metadataProvider.getConfig();
            orderFields = Boolean.parseBoolean((String) config
                    .getOrDefault(CompilerProperties.COMPILER_ORDERED_FIELDS_KEY, String.valueOf(orderFields)));
        }

        List<Mutable<ILogicalExpression>> args = f.getArguments();
        List<String> namesList = new ArrayList<>();
        List<IAType> typesList = new ArrayList<>();
        // The following set of names do not belong to the closed part,
        // but are additional possible field names. For example, a field "foo" with type
        // ANY cannot be in the closed part, but "foo" is a possible field name.
        Set<String> allPossibleAdditionalFieldNames = new HashSet<>();
        LinkedHashSet<String> allPossibleFieldNamesOrdered = new LinkedHashSet<>();
        boolean canProvideAdditionFieldInfo = true;
        boolean isOpen = false;
        for (int i = 0; i < fieldValueTypes.length; i++) {
            IAType t2 = fieldValueTypes[i];
            String fieldName = ConstantExpressionUtil.getStringConstant(args.get(2 * i).getValue());
            if (fieldName != null && t2 != null && TypeHelper.isClosed(t2)) {
                if (namesList.contains(fieldName)) {
                    throw new CompilationException(ErrorCode.DUPLICATE_FIELD_NAME, f.getSourceLocation(),
                            LogRedactionUtil.userData(fieldName));
                }
                namesList.add(fieldName);
                if (t2.getTypeTag() == ATypeTag.UNION) {
                    AUnionType unionType = (AUnionType) t2;
                    t2 = AUnionType.createUnknownableType(unionType.getActualType());
                }
                typesList.add(t2);
            } else {
                if (canProvideAdditionFieldInfo && fieldName != null) {
                    allPossibleAdditionalFieldNames.add(fieldName);
                } else {
                    canProvideAdditionFieldInfo = false;
                }
                isOpen = true;
            }
            allPossibleFieldNamesOrdered.add(fieldName);
        }
        if (f.hasAnnotation(isTransformRecordAnnotation.class)) {
            isOpen = true;
        }
        String[] fieldNames = namesList.toArray(new String[0]);
        IAType[] fieldTypes = typesList.toArray(new IAType[0]);
        ARecordType resultType;
        if (isOpen && canProvideAdditionFieldInfo) {
            if (orderFields) {
                resultType = new ARecordType(null, fieldNames, fieldTypes, isOpen, allPossibleAdditionalFieldNames,
                        allPossibleFieldNamesOrdered);
            } else {
                resultType = new ARecordType(null, fieldNames, fieldTypes, isOpen, allPossibleAdditionalFieldNames);
            }
            resultType.getAnnotations().add(new RecordFieldOrderAnnotation(allPossibleFieldNamesOrdered));
        } else {
            resultType = new ARecordType(null, fieldNames, fieldTypes, isOpen);
        }
        return resultType;
    }
}
