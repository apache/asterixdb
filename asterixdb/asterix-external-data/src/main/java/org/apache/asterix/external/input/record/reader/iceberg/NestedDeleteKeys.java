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
package org.apache.asterix.external.input.record.reader.iceberg;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

/**
 * Reads the equality delete keys that are fields of a struct from where the files have them.
 * <p>
 * Iceberg's {@link org.apache.iceberg.data.DeleteFilter} adds the key columns a scan does not read to the columns it
 * reads, but adds the field of a struct, {@code s.k}, as a top-level column {@code k}. No file has that column, so an
 * optional key reads as null in the delete file and in every row, and every row is deleted; a required key fails the
 * read. Adding {@code s} with only {@code k} in it first leaves Iceberg nothing to add.
 *
 * @see <a href="https://github.com/apache/iceberg/issues/18620">Iceberg issue 18620</a>
 */
final class NestedDeleteKeys {

    private NestedDeleteKeys() {
    }

    /**
     * @param task the data file and the deletes that apply to it
     * @param tableSchema the schema the scan's snapshot is read with
     * @param requestedSchema the top-level columns of {@code tableSchema} the scan reads, each of them whole
     * @return {@code requestedSchema}, followed by the structs it does not read that hold a key of {@code task}'s
     *         equality deletes, narrowed to those keys; {@code requestedSchema} itself when there are none
     */
    static Schema addMissing(FileScanTask task, Schema tableSchema, Schema requestedSchema) {
        Set<Integer> missing = new HashSet<>();
        for (DeleteFile delete : task.deletes()) {
            if (delete.content() == FileContent.EQUALITY_DELETES) {
                for (int keyId : delete.equalityFieldIds()) {
                    // Iceberg adds a top-level key correctly, and reports a key the table does not have
                    if (requestedSchema.findField(keyId) == null && tableSchema.asStruct().field(keyId) == null
                            && tableSchema.findField(keyId) != null) {
                        missing.add(keyId);
                    }
                }
            }
        }
        if (missing.isEmpty()) {
            return requestedSchema;
        }
        List<Types.NestedField> columns = new ArrayList<>(requestedSchema.columns());
        for (Types.NestedField keyColumn : TypeUtil.select(tableSchema, missing).columns()) {
            if (requestedSchema.findField(keyColumn.fieldId()) != null) {
                // Left to Iceberg, this would silently delete every row
                throw new IllegalStateException(
                        "column " + keyColumn.name() + " is read without the equality delete key it holds");
            }
            columns.add(keyColumn);
        }
        return new Schema(columns);
    }
}
