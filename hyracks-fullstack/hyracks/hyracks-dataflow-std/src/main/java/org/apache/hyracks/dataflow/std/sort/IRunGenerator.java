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
package org.apache.hyracks.dataflow.std.sort;

import java.util.List;

import org.apache.hyracks.api.comm.IFrameWriter;
import org.apache.hyracks.api.job.profiling.IOperatorStats;
import org.apache.hyracks.dataflow.common.io.GeneratedRunFileReader;

/**
 * @author pouria
 *         Interface for the Run Generator
 */
public interface IRunGenerator extends IFrameWriter {

    /**
     * @return the list of generated (sorted) runs
     */
    List<GeneratedRunFileReader> getRuns();

    ISorter getSorter();

    /**
     * Sets the operator stats used to track the number of bytes spilled to disk while generating runs.
     */
    void setStats(IOperatorStats stats);
}
