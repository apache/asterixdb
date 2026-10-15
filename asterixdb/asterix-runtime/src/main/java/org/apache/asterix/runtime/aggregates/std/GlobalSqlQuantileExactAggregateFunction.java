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

package org.apache.asterix.runtime.aggregates.std;

import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.api.context.IEvaluatorContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.dataflow.std.sort.RunMergingFrameReader;

/**
 * The global step of an exact quantile, the only step that uses the level.
 */
public class GlobalSqlQuantileExactAggregateFunction extends AbstractGlobalSqlSortedValuesAggregateFunction {

    private final double level;

    /**
     * @param level the level, which the compiler has already checked
     * @throws IllegalStateException if the level is not from 0 to 1
     */
    public GlobalSqlQuantileExactAggregateFunction(IScalarEvaluatorFactory[] args, IEvaluatorContext context,
            SourceLocation sourceLoc, double level) throws HyracksDataException {
        super(args, context, sourceLoc, QuantileExactHelper.QUANTILE_EXACT);
        this.level = QuantileExactHelper.checkLevel(level);
    }

    @Override
    protected boolean findFinalValue(RunMergingFrameReader merger) throws HyracksDataException {
        return readValueAt(merger, QuantileExactHelper.position(level, count));
    }
}
