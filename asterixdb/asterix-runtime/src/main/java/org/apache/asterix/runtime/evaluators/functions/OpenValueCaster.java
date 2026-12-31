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

package org.apache.asterix.runtime.evaluators.functions;

import java.util.Set;

import org.apache.asterix.om.pointables.base.DefaultOpenFieldType;
import org.apache.asterix.om.typecomputer.impl.TypeComputeUtils;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.types.TypeHelper;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;

/**
 * Prepares a value to be written to the open part of a record. A value in the open part must be self-describing, which
 * a closed object, or an array or multiset with typed items, is not: such a value is cast to the default open type of
 * its type tag. A value whose static type is already fully open is passed through.
 */
public final class OpenValueCaster {

    /**
     * Passes every value through, for values known to be self-describing, e.g. those in the open part of a record.
     */
    public static final OpenValueCaster NONE = new OpenValueCaster(null);

    private final IPointable input;
    private final IPointable result;
    private final CastTypeEvaluator caster;

    private OpenValueCaster(IAType valueType) {
        if (valueType == null) {
            input = null;
            result = null;
            caster = null;
            return;
        }
        IPointable in = new VoidPointable();
        input = in;
        result = new VoidPointable();
        caster = new CastTypeEvaluator(DefaultOpenFieldType.getDefaultOpenFieldType(valueType.getTypeTag()), valueType,
                (tuple, value) -> value.set(in), null);
    }

    /**
     * @param valueType
     *            the static type of the values this caster will receive
     * @return a caster for values of {@code valueType}; it is not thread-safe
     */
    public static OpenValueCaster forType(IAType valueType) {
        IAType actualType = TypeComputeUtils.getActualType(valueType);
        return TypeHelper.isFullyOpen(actualType) ? NONE : new OpenValueCaster(actualType);
    }

    /**
     * @param recType
     *            the static type of the records whose fields will be cast, or {@code null} if it has no closed fields
     * @return casters for the fields of those records, created on first use
     */
    public static FieldCasters forFields(ARecordType recType) {
        return new FieldCasters(recType == null ? new IAType[0] : closedFieldTypes(recType));
    }

    private static IAType[] closedFieldTypes(ARecordType recType) {
        Set<String> orderedFields = recType.getAllOrderedFields();
        // a record pointable gives the closed fields first, unless the type orders its fields, open ones included
        return orderedFields == null ? recType.getFieldTypes()
                : orderedFields.stream().map(recType::getFieldType).toArray(IAType[]::new);
    }

    /**
     * @param value
     *            a tagged value of the static type this caster was created for
     * @return {@code value} itself, or a pointable holding it cast to open that is valid until the next call
     */
    public IPointable toOpen(IPointable value) throws HyracksDataException {
        if (caster == null) {
            return value;
        }
        input.set(value);
        caster.evaluate(null, result);
        return result;
    }

    /**
     * Casters for the fields of a record, indexed as by a record pointable. A closed field's caster is created only
     * when it is first asked for, since most closed fields are never written to the open part.
     */
    public static final class FieldCasters {
        private final IAType[] closedFieldTypes;
        private final OpenValueCaster[] closedFieldCasters;

        private FieldCasters(IAType[] closedFieldTypes) {
            this.closedFieldTypes = closedFieldTypes;
            closedFieldCasters = new OpenValueCaster[closedFieldTypes.length];
        }

        /**
         * @param fieldIdx
         *            the index of a field in the record pointable
         * @return the caster for that field's value
         */
        public OpenValueCaster get(int fieldIdx) {
            IAType type = getClosedType(fieldIdx);
            if (type == null) {
                return NONE;
            }
            OpenValueCaster caster = closedFieldCasters[fieldIdx];
            if (caster == null) {
                caster = forType(type);
                closedFieldCasters[fieldIdx] = caster;
            }
            return caster;
        }

        /**
         * @return the static type of the field at that index in the record pointable, or {@code null} if it is open
         */
        public IAType getClosedType(int fieldIdx) {
            return fieldIdx < closedFieldTypes.length ? closedFieldTypes[fieldIdx] : null;
        }
    }
}
