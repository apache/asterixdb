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

package org.apache.hyracks.storage.am.rtree.impls;

import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;

/**
 * Parallel lists of (pageId, pageLsn, pageIndex). Used either as a stack (add / getLast* / moveLast) or as a
 * queue consumed from {@link #first()} onwards (getFirst* / moveFirst / addFirst / isLast).
 */
public class PathList {
    private final IntArrayList pageIds;
    private final LongArrayList pageLsns;
    private final IntArrayList pageIndexes;
    private int first;

    public PathList(int initialCapacity) {
        pageIds = new IntArrayList(initialCapacity);
        pageLsns = new LongArrayList(initialCapacity);
        pageIndexes = new IntArrayList(initialCapacity);
    }

    public int size() {
        return pageIds.size();
    }

    public int first() {
        return first;
    }

    public void add(int pageId, long pageLsn, int pageIndex) {
        pageIds.add(pageId);
        pageLsns.add(pageLsn);
        pageIndexes.add(pageIndex);
    }

    /** Inserts the entry at the head of the unconsumed part of the list, so it is the next one consumed. */
    public void addFirst(int pageId, long pageLsn, int pageIndex) {
        pageIds.add(first, pageId);
        pageLsns.add(first, pageLsn);
        pageIndexes.add(first, pageIndex);
    }

    public int getFirstPageId() {
        return pageIds.getInt(first);
    }

    public long getFirstPageLsn() {
        return pageLsns.getLong(first);
    }

    public int getFirstPageIndex() {
        return pageIndexes.getInt(first);
    }

    public int getLastPageId() {
        return pageIds.topInt();
    }

    public long getLastPageLsn() {
        return pageLsns.topLong();
    }

    public int getLastPageIndex() {
        return pageIndexes.topInt();
    }

    public int getPageId(int i) {
        return pageIds.getInt(i);
    }

    public long getPageLsn(int i) {
        return pageLsns.getLong(i);
    }

    public int getPageIndex(int i) {
        return pageIndexes.getInt(i);
    }

    public void setPageLsn(int i, long pageLsn) {
        pageLsns.set(i, pageLsn);
    }

    public void moveFirst() {
        first++;
    }

    /** Removes the last entry; a no-op on an empty list. */
    public void moveLast() {
        if (!pageIds.isEmpty()) {
            pageIds.popInt();
            pageLsns.popLong();
            pageIndexes.popInt();
        }
    }

    public boolean isLast() {
        return pageIds.size() == first;
    }

    public void clear() {
        pageIds.clear();
        pageLsns.clear();
        pageIndexes.clear();
        first = 0;
    }

    public boolean isEmpty() {
        return pageIds.isEmpty();
    }
}
