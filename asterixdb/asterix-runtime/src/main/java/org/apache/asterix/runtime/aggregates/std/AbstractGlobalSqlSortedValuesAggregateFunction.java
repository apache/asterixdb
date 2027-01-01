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
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.dataflow.common.data.accessors.IFrameTupleReference;
import org.apache.hyracks.dataflow.std.sort.RunMergingFrameReader;

/**
 * The global step of an {@link AbstractSortedValuesAggregateFunction}: it merges the sorted files of the other steps
 * and reads the answer from the merged order.
 */
public abstract class AbstractGlobalSqlSortedValuesAggregateFunction extends AbstractSortedValuesAggregateFunction {

    public AbstractGlobalSqlSortedValuesAggregateFunction(IScalarEvaluatorFactory[] args, IEvaluatorContext context,
            SourceLocation sourceLoc, String functionName) throws HyracksDataException {
        super(args, context, sourceLoc, functionName);
    }

    @Override
    protected abstract boolean findFinalValue(RunMergingFrameReader merger) throws HyracksDataException;

    @Override
    public void step(IFrameTupleReference tuple) throws HyracksDataException {
        processPartialResults(tuple);
    }

    @Override
    public void finish(IPointable result) throws HyracksDataException {
        finishFinalResult(result);
    }

    @Override
    public void finishPartial(IPointable result) throws HyracksDataException {
        finishPartialResult(result);
    }
}
