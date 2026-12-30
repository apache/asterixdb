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
package org.apache.asterix.runtime.evaluators.functions.sparsevector;

import java.io.Serial;

import org.apache.asterix.om.typecomputer.impl.TypeComputeUtils;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.utils.RecordUtil;
import org.apache.asterix.runtime.evaluators.base.AbstractScalarFunctionDynamicDescriptor;

public abstract class AbstractSparseVectorArgsDescriptor extends AbstractScalarFunctionDynamicDescriptor {

    @Serial
    private static final long serialVersionUID = 1L;

    protected ARecordType arg0RecType = RecordUtil.FULLY_OPEN_RECORD_TYPE;
    protected ARecordType arg1RecType = RecordUtil.FULLY_OPEN_RECORD_TYPE;

    @Override
    public void setImmutableStates(Object... states) {
        arg0RecType = toRecordType((IAType) states[0]);
        arg1RecType = toRecordType((IAType) states[1]);
    }

    private static ARecordType toRecordType(IAType type) {
        ARecordType recordType = TypeComputeUtils.extractRecordType(type);
        return recordType != null ? recordType : RecordUtil.FULLY_OPEN_RECORD_TYPE;
    }
}
