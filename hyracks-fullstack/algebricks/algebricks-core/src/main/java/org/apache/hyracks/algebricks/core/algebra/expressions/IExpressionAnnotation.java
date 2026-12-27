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
package org.apache.hyracks.algebricks.core.algebra.expressions;

/**
 *  Represents an expression annotation.
 *  <ol>
 *  <li>Implementation classes are used as keys in the expression annotation map</li>
 *  <li>Each annotation instance must be an immutable object</li>
 *  </ol>
 */
public interface IExpressionAnnotation {

    /**
     * Returns whether this annotation changes how the annotated call may be evaluated, so that two calls that are
     * otherwise equal but differ in such annotations are not equivalent and must not be merged by common
     * expression elimination. For example, a call that may be answered approximately by an index is not
     * equivalent to the same call that must be exact. Hints and estimates that do not change the result of the
     * call keep the default, {@code false}.
     *
     * @return {@code true} if calls that differ in this annotation must be kept apart
     */
    default boolean distinguishesCalls() {
        return false;
    }
}
