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
package org.apache.asterix.runtime.evaluators.functions.records;

import java.util.List;

import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.runtime.evaluators.functions.PointableHelper;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IPointable;

class RecordPutEvaluator extends AbstractRecordAddPutEvaluator {
    // only the top-level fields are needed: parsing the whole input made every put cost as much as the object
    private final ObjectFields inputFields;

    RecordPutEvaluator(IScalarEvaluator eval0, IScalarEvaluator eval1, IScalarEvaluator eval2, ARecordType outRecType,
            ARecordType inRecType, IAType newFieldValueType) {
        super(eval0, eval1, eval2, outRecType, inRecType, newFieldValueType);
        inputFields = ObjectFields.canRead(inRecType) ? new ObjectFields() : null;
    }

    @Override
    protected void buildOutputRecord(IPointable result) throws HyracksDataException {
        resultStorage.reset();
        outRecordBuilder.reset(outRecType);
        final List<? extends IPointable> fieldNames;
        final List<? extends IPointable> fieldValues;
        if (inputFields != null) {
            inputFields.read(inputPointable.getByteArray(), inputPointable.getStartOffset());
            fieldNames = inputFields.names();
            fieldValues = inputFields.values();
        } else {
            inputRecordPointable.set(inputPointable);
            fieldNames = inputRecordPointable.getFieldNames();
            fieldValues = inputRecordPointable.getFieldValues();
        }
        boolean newFieldFound = false;
        for (int i = 0, fieldCount = fieldNames.size(); i < fieldCount; i++) {
            final IPointable fieldName = fieldNames.get(i);
            final IPointable fieldValue = fieldValues.get(i);
            if (PointableHelper.isEqual(fieldName, newFieldNamePointable, stringBinaryComparator)) {
                newFieldFound = true;
                if (!newFieldValueIsMissing) {
                    addField(newFieldNamePointable, newFieldValuePointable, newFieldValueCaster);
                }
            } else {
                addInputField(fieldName, fieldValue, i);
            }
        }
        if (!newFieldFound) {
            addField(newFieldNamePointable, newFieldValuePointable, newFieldValueCaster);
        }
        outRecordBuilder.write(resultOutput, true);
    }
}
