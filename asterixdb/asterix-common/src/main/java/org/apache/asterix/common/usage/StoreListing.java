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

import java.util.EnumMap;
import java.util.Map;

/**
 * What listing one external store returned for one statement: the keys it listed, those it left out and why, and the
 * list requests it made. Recorded through an {@link ExternalListingScope}.
 */
public final class StoreListing {

    private long listedFiles;
    private long listRequests;
    private final Map<ListingFilterReason, Long> filtered = new EnumMap<>(ListingFilterReason.class);

    void addListed(long files) {
        listedFiles += files;
    }

    void addListRequest() {
        listRequests++;
    }

    void addFiltered(ListingFilterReason reason, long files) {
        filtered.merge(reason, files, Long::sum);
    }

    /** @return the keys the store's listing returned, before any was left out */
    public long getListedFiles() {
        return listedFiles;
    }

    /** @return the keys left out, for every reason */
    public long getFilteredFiles() {
        long total = 0;
        for (long files : filtered.values()) {
            total += files;
        }
        return total;
    }

    /** @return the keys left out for the given reason */
    public long getFilteredFiles(ListingFilterReason reason) {
        return filtered.getOrDefault(reason, 0L);
    }

    /**
     * @return the list requests made: one per page where the store's client exposes its pages, one per listing
     *         where it does not
     */
    public long getListRequests() {
        return listRequests;
    }

    @Override
    public String toString() {
        return "{listed: " + listedFiles + ", filtered: " + filtered + ", requests: " + listRequests + "}";
    }
}
