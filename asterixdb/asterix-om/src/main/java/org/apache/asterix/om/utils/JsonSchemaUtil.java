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
package org.apache.asterix.om.utils;

import java.util.Collection;

import org.apache.asterix.om.types.ATypeTag;

/**
 * Maps ADM types to JSON Schema (draft 2020-12) keywords. Shared by the row and column schema printers so the
 * inferred schemas they produce stay identical in form.
 */
public final class JsonSchemaUtil {
    public static final String SCHEMA_URI = "https://json-schema.org/draft/2020-12/schema";

    private JsonSchemaUtil() {
    }

    /**
     * @return the JSON Schema {@code type} of values with the given tag
     * @throws IllegalStateException if the tag has no JSON Schema mapping
     */
    public static String getType(ATypeTag tag) {
        switch (tag) {
            case OBJECT:
                return "object";
            case ARRAY:
            case MULTISET:
                return "array";
            case NULL:
            case MISSING:
                return "null";
            case BOOLEAN:
                return "boolean";
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
                return "integer";
            case FLOAT:
            case DOUBLE:
                return "number";
            case STRING:
            case UUID:
                return "string";
            default:
                throw new IllegalStateException("Unsupported type " + tag);
        }
    }

    /**
     * Whether a union alternative of type {@code tag} can be left out because a broader alternative accepts all its
     * values: {@code number} accepts integers, and a plain {@code string} accepts uuids (their {@code format} is only
     * an annotation by default). Two alternatives that both match make {@code oneOf} reject the value.
     *
     * @param tag the alternative's type
     * @param unionTags the types of all the union's alternatives
     */
    public static boolean isCoveredByAnother(ATypeTag tag, Collection<ATypeTag> unionTags) {
        if (tag == ATypeTag.UUID) {
            return unionTags.contains(ATypeTag.STRING);
        }
        return "integer".equals(getType(tag)) && unionTags.stream().anyMatch(t -> "number".equals(getType(t)));
    }

    /**
     * @return the JSON Schema {@code format} refining the type, or null if there is none
     */
    public static String getFormat(ATypeTag tag) {
        return tag == ATypeTag.UUID ? "uuid" : null;
    }
}
