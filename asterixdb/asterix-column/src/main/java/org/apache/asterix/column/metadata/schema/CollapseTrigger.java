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
package org.apache.asterix.column.metadata.schema;

/** Why an object node collapsed; see {@link CollapseDetector} for the detector's triggers. */
public enum CollapseTrigger {
    /** New names in several consecutive windows of documents. */
    RATE("rate", true),
    /**
     * One window, or one document over all its visits of the node, minting as many names as a whole fast streak may:
     * a single very wide document.
     */
    WIDE_WINDOW("wide window", true),
    /** Most children absent from a batch, most of the present ones new. */
    SPARSITY("sparsity", true),
    /** Children minted after another started growing, growing in turn. */
    GROWING_CHILDREN("growing children", true),
    /**
     * Born collapsed: a node created under a collapsed node's map, or by a promotion out of one, copies its shape.
     * Not a decision of its own, so {@link ColumnSchemaStats} does not count it.
     */
    INHERITED("shape of the map's values", false);

    private final String description;
    private final boolean detected;

    CollapseTrigger(String description, boolean detected) {
        this.description = description;
        this.detected = detected;
    }

    /** How the trigger is described in the log. */
    public String getDescription() {
        return description;
    }

    /** Whether the collapse detector decides it, rather than the node inheriting it. */
    public boolean isDetected() {
        return detected;
    }
}
