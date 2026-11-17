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
package org.apache.asterix.app.result.fields;

import java.io.PrintWriter;
import java.util.Iterator;
import java.util.Map;

import org.apache.asterix.common.api.IResponseFieldPrinter;
import org.apache.hyracks.util.JSONUtil;

/** Prints several top-level fields whose values are already JSON, in the order given. */
public class JsonFieldsPrinter implements IResponseFieldPrinter {

    private final Map<String, String> fields;

    public JsonFieldsPrinter(Map<String, String> fields) {
        this.fields = fields;
    }

    @Override
    public void print(PrintWriter pw) {
        for (Iterator<Map.Entry<String, String>> it = fields.entrySet().iterator(); it.hasNext();) {
            Map.Entry<String, String> field = it.next();
            pw.append('\t').append(JSONUtil.quoteAndEscape(field.getKey())).append(": ").append(field.getValue());
            if (it.hasNext()) {
                pw.append(",\n");
            }
        }
    }

    @Override
    public String getName() {
        return String.join(",", fields.keySet());
    }
}
