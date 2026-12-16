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
package org.apache.asterix.external.util;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** A configuration that records every key looked up in it, to show which settings a client builder reads. */
public final class RecordingMap extends HashMap<String, String> {
    private static final long serialVersionUID = 1L;
    private final TreeSet<String> asked = new TreeSet<>();

    public RecordingMap(Map<String, String> initial) {
        super(initial);
    }

    /** The keys looked up so far. */
    public Set<String> asked() {
        return asked;
    }

    @Override
    public String get(Object key) {
        asked.add((String) key);
        return super.get(key);
    }

    @Override
    public boolean containsKey(Object key) {
        asked.add((String) key);
        return super.containsKey(key);
    }

    @Override
    public String getOrDefault(Object key, String defaultValue) {
        asked.add((String) key);
        return super.getOrDefault(key, defaultValue);
    }
}
