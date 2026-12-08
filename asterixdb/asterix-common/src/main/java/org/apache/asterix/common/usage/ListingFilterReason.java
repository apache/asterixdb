/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 *
 */
package org.apache.asterix.common.usage;

import java.util.Locale;

/**
 * Why listing an external store left out a key it returned. The list is closed, so that anything keyed on it stays
 * bounded.
 */
public enum ListingFilterReason {
    /** the key names no file: it is empty, ends with a slash, or the store reports it as a directory */
    NOT_A_FILE,
    /** the key failed the collection's include or exclude patterns */
    INCLUDE_EXCLUDE,
    /** the key failed the filter on the values computed from the collection's path, or could not be matched to it */
    PATH_FILTER;

    private final String label = name().toLowerCase(Locale.ROOT);

    /** @return the reason's name in lower case, such as {@code include_exclude} */
    public String label() {
        return label;
    }
}
