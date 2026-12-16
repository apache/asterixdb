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
package org.apache.hyracks.storage.am.lsm.invertedindex.search;

import java.nio.ByteBuffer;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.primitive.DoublePointable;
import org.apache.hyracks.dataflow.std.buffermanager.ISimpleFrameBufferManager;

/**
 * A min-heap for the top k candidates of a WAND search, stored in the text-search memory.
 */
final class WANDTopKCandidates {

    private final ISimpleFrameBufferManager bufferManager;
    private final int frameSize;
    private final int slotLength;
    private final byte[] swapSlot;
    private ByteBuffer buffer;
    private byte[] bytes;
    private int base;
    private int capacity;
    private int size;

    WANDTopKCandidates(ISimpleFrameBufferManager bufferManager, int frameSize, int pkLength) {
        this.bufferManager = bufferManager;
        this.frameSize = frameSize;
        this.slotLength = Double.BYTES + pkLength;
        this.swapSlot = new byte[slotLength];
    }

    /** @return false if there is not enough text-search memory */
    boolean reserve(int k) throws HyracksDataException {
        release();
        long length = ((long) k * slotLength + frameSize - 1) / frameSize * frameSize;
        if (length > Integer.MAX_VALUE) {
            return false;
        }
        buffer = bufferManager.acquireFrame((int) length);
        if (buffer == null) {
            return false;
        }
        bytes = buffer.array();
        base = buffer.arrayOffset();
        capacity = k;
        return true;
    }

    void release() {
        if (buffer != null) {
            bufferManager.releaseFrame(buffer);
            buffer = null;
            bytes = null;
        }
        capacity = 0;
        size = 0;
    }

    int size() {
        return size;
    }

    boolean isFull() {
        return size == capacity;
    }

    double minScore() {
        return score(0);
    }

    void offer(double score, byte[] pk) {
        int slot = isFull() ? 0 : size++;
        int offset = slotOffset(slot);
        DoublePointable.setDouble(bytes, offset, score);
        System.arraycopy(pk, 0, bytes, offset + Double.BYTES, slotLength - Double.BYTES);
        if (slot == 0) {
            siftDown(0);
        } else {
            siftUp(slot);
        }
    }

    byte[] getBytes() {
        return bytes;
    }

    int getPKOffset(int i) {
        return slotOffset(i) + Double.BYTES;
    }

    private double score(int slot) {
        return DoublePointable.getDouble(bytes, slotOffset(slot));
    }

    private int slotOffset(int slot) {
        return base + slot * slotLength;
    }

    private void siftUp(int slot) {
        while (slot > 0) {
            int parent = (slot - 1) >>> 1;
            if (score(parent) <= score(slot)) {
                return;
            }
            swap(parent, slot);
            slot = parent;
        }
    }

    private void siftDown(int slot) {
        while (true) {
            int smallest = slot;
            int left = 2 * slot + 1;
            int right = left + 1;
            if (left < size && score(left) < score(smallest)) {
                smallest = left;
            }
            if (right < size && score(right) < score(smallest)) {
                smallest = right;
            }
            if (smallest == slot) {
                return;
            }
            swap(slot, smallest);
            slot = smallest;
        }
    }

    private void swap(int a, int b) {
        int offsetA = slotOffset(a);
        int offsetB = slotOffset(b);
        System.arraycopy(bytes, offsetA, swapSlot, 0, slotLength);
        System.arraycopy(bytes, offsetB, bytes, offsetA, slotLength);
        System.arraycopy(swapSlot, 0, bytes, offsetB, slotLength);
    }
}
