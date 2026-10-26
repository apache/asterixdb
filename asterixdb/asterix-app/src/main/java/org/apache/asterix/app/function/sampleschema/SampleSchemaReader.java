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
package org.apache.asterix.app.function.sampleschema;

import java.io.IOException;

import org.apache.asterix.app.function.FunctionReader;
import org.apache.asterix.external.api.IRawRecord;
import org.apache.asterix.external.input.record.CharArrayRecord;
import org.apache.asterix.runtime.schemainference.RowMetadata;
import org.apache.asterix.runtime.schemainference.utils.JSONRowSchemaADMRecordBuilderVisitor;
import org.apache.hyracks.api.exceptions.HyracksDataException;

public class SampleSchemaReader extends FunctionReader {

    private final CharArrayRecord record;
    private final String schemaJson;
    private boolean hasNext;

    SampleSchemaReader(RowMetadata rowMetadata) throws HyracksDataException {
        this.record = new CharArrayRecord();
        this.hasNext = true;
        this.schemaJson = new JSONRowSchemaADMRecordBuilderVisitor(rowMetadata.getFieldNamesDictionary())
                .buildString(rowMetadata.getRoot());
    }

    @Override
    public boolean hasNext() throws Exception {
        return hasNext;
    }

    @Override
    public IRawRecord<char[]> next() throws IOException {
        record.reset();
        String result = "{\"Schema\":" + schemaJson + "}";
        record.append(result.toCharArray());
        record.endRecord();
        hasNext = false;
        return record;
    }
}
