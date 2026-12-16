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
import java.util.Locale;
import java.util.function.Consumer;

/**
 * Lets the code that lists an external store record what it listed into the usage of the statement being compiled,
 * without that statement being passed down to it. The scope is opened around the configuration of an external source
 * and is bound to the opening thread, which is the one that lists. Outside any scope - a feed, a test, a listing done
 * on a node - recording does nothing.
 *
 * <pre>
 * try (ExternalListingScope scope = ExternalListingScope.open(usage, adapterName)) {
 *     // configure the source; its lister calls listRequest(), listed(n) and filtered(reason)
 * }
 * </pre>
 *
 * Scopes nest: recording goes to the innermost, and closing one restores the scope that was open when it was opened.
 * So code that learns which store an adapter really lists, or which source it lists there, such as an adapter
 * resolving a link to its type and the collection it serves, can open a scope for it inside the one opened under the
 * adapter's name, with {@link #openStore(String)} or {@link #openSource(String, String...)}. A store or source is
 * entered in the usage only when something is recorded for it, so an outer scope that records nothing leaves no entry
 * behind.
 */
public final class ExternalListingScope implements AutoCloseable {

    private static final ThreadLocal<ExternalListingScope> CURRENT = new ThreadLocal<>();

    private final StatementUsage usage;
    private final String store;
    private final ListingSource source;
    private final ExternalListingScope previous;
    private StoreListing storeListing;
    private StoreListing sourceListing;
    private boolean closed;

    private ExternalListingScope(StatementUsage usage, String store, ListingSource source,
            ExternalListingScope previous) {
        this.usage = usage;
        this.store = store;
        this.source = source;
        this.previous = previous;
    }

    /**
     * Opens a scope recording into the given usage, under the given store. Close it on the thread that opened it.
     *
     * @param usage the statement's usage, or null to record nothing until the scope is closed
     * @param store the store's name, such as the adapter's; it is recorded in lower case
     */
    public static ExternalListingScope open(StatementUsage usage, String store) {
        return push(usage, store.toLowerCase(Locale.ROOT), null);
    }

    /**
     * Opens a scope recording into the usage of the scope open on this thread, under the given store: for code that
     * learns which store a source really lists only once its configuration has begun. Outside any scope it records
     * nothing, as the scope it nests in would not have either. Close it on the thread that opened it.
     *
     * @param store the store's name; it is recorded in lower case
     */
    public static ExternalListingScope openStore(String store) {
        return push(currentUsage(), store.toLowerCase(Locale.ROOT), null);
    }

    /**
     * As {@link #openStore(String)}, and also records under the source the given names identify, such as the
     * collection being configured, so that sources listed in the same store by one statement are told apart.
     *
     * @param store the store's name; it is recorded in lower case
     * @param names the names of the source, in an order the caller chooses and reads back in the same order
     */
    public static ExternalListingScope openSource(String store, String... names) {
        String lowerCaseStore = store.toLowerCase(Locale.ROOT);
        return push(currentUsage(), lowerCaseStore, new ListingSource(lowerCaseStore, List.of(names)));
    }

    private static StatementUsage currentUsage() {
        ExternalListingScope current = CURRENT.get();
        return current != null ? current.usage : null;
    }

    private static ExternalListingScope push(StatementUsage usage, String store, ListingSource source) {
        ExternalListingScope scope = new ExternalListingScope(usage, store, source, CURRENT.get());
        CURRENT.set(scope);
        return scope;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (previous != null) {
            CURRENT.set(previous);
        } else {
            CURRENT.remove();
        }
    }

    /** Records keys a listing returned, before any is left out. */
    public static void listed(long files) {
        record(listing -> listing.addListed(files));
    }

    /** Records a key the listing returned and left out. */
    public static void filtered(ListingFilterReason reason) {
        record(listing -> listing.addFiltered(reason, 1));
    }

    /** Records one list request made to the store: a page fetched, or a listing whose pages are not exposed. */
    public static void listRequest() {
        record(StoreListing::addListRequest);
    }

    private static void record(Consumer<StoreListing> update) {
        ExternalListingScope scope = CURRENT.get();
        if (scope == null || scope.usage == null) {
            return;
        }
        if (scope.storeListing == null) {
            scope.storeListing = scope.usage.listing(scope.store);
        }
        update.accept(scope.storeListing);
        if (scope.source != null) {
            if (scope.sourceListing == null) {
                scope.sourceListing = scope.usage.listing(scope.source);
            }
            update.accept(scope.sourceListing);
        }
    }
}
