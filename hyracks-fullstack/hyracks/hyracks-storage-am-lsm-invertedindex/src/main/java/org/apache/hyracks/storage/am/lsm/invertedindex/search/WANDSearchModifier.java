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

import org.apache.hyracks.storage.am.lsm.invertedindex.api.IInvertedIndexSearchModifier;

public class WANDSearchModifier implements IInvertedIndexSearchModifier {

    private final double initialScoreThreshold;
    private double scoreThreshold;
    private final int topK;

    public WANDSearchModifier(double scoreThreshold, int topK) {
        this.initialScoreThreshold = scoreThreshold;
        this.scoreThreshold = scoreThreshold;
        this.topK = topK;
    }

    @Override
    public int getOccurrenceThreshold(int numQueryTokens) {
        return 1;
    }

    @Override
    public int getNumPrefixLists(int occurrenceThreshold, int numInvLists) {
        return numInvLists;
    }

    @Override
    public short getNumTokensLowerBound(short numQueryTokens) {
        return -1;
    }

    @Override
    public short getNumTokensUpperBound(short numQueryTokens) {
        return -1;
    }

    public double getScoreThreshold() {
        return scoreThreshold;
    }

    public void updateScoreThreshold(double threshold) {
        if (threshold > scoreThreshold) {
            scoreThreshold = threshold;
        }
    }

    public void resetScoreThreshold() {
        scoreThreshold = initialScoreThreshold;
    }

    public int getTopK() {
        return topK;
    }
}
