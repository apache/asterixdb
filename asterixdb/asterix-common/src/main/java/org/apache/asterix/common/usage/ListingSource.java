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

import java.util.List;

/**
 * A source listed in an external store, as the code that configured it named it: for example a collection over the
 * store, named by its database, scope and name. Listing is recorded under the store and, where the source was named,
 * under the source too, so that a statement reading several sources in one store can tell them apart.
 *
 * @param store the store's name, in lower case, such as {@code s3}
 * @param names the names the caller gave the source, in the caller's order
 */
public record ListingSource(String store, List<String> names) {

    public ListingSource {
        names = List.copyOf(names);
    }
}
