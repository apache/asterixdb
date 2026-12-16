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
package org.apache.asterix.common.vector;

import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Collectors;

public enum SparseVectorSearchAlgorithm {
    WAND("wand");

    private final String label;

    SparseVectorSearchAlgorithm(String label) {
        this.label = label;
    }

    public String label() {
        return label;
    }

    public static SparseVectorSearchAlgorithm fromLabel(String label) {
        if (label == null) {
            return null;
        }
        String normalized = label.toLowerCase(Locale.ROOT).trim();
        for (SparseVectorSearchAlgorithm algorithm : values()) {
            if (algorithm.label.equals(normalized)) {
                return algorithm;
            }
        }
        return null;
    }

    public static String labelList() {
        return Arrays.stream(values()).map(algorithm -> algorithm.label.toUpperCase(Locale.ROOT))
                .collect(Collectors.joining(", "));
    }
}
