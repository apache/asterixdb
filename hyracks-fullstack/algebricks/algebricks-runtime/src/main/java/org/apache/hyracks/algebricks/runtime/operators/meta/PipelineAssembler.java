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
package org.apache.hyracks.algebricks.runtime.operators.meta;

import static org.apache.hyracks.dataflow.std.util.ProfilingUtils.profiling;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.hyracks.algebricks.runtime.base.AlgebricksPipeline;
import org.apache.hyracks.algebricks.runtime.base.EnforcePushRuntime;
import org.apache.hyracks.algebricks.runtime.base.INestedTupleSourceRuntime;
import org.apache.hyracks.algebricks.runtime.base.IProfiledPushRuntime;
import org.apache.hyracks.algebricks.runtime.base.IPushRuntime;
import org.apache.hyracks.algebricks.runtime.base.IPushRuntimeFactory;
import org.apache.hyracks.algebricks.runtime.base.ProfiledPushRuntime;
import org.apache.hyracks.algebricks.runtime.operators.base.AbstractOneInputOneOutputOneFramePushRuntime;
import org.apache.hyracks.algebricks.runtime.operators.std.EmptyTupleSourceRuntimeFactory;
import org.apache.hyracks.algebricks.runtime.operators.std.NestedTupleSourceRuntimeFactory;
import org.apache.hyracks.api.comm.IFrameWriter;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.EnforceFrameWriter;
import org.apache.hyracks.api.dataflow.IIntrospectingOperator;
import org.apache.hyracks.api.dataflow.ITimedWriter;
import org.apache.hyracks.api.dataflow.ProfiledFrameWriter;
import org.apache.hyracks.api.dataflow.value.RecordDescriptor;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobFlag;
import org.apache.hyracks.api.job.profiling.IOperatorStats;
import org.apache.hyracks.api.job.profiling.NoOpOperatorStats;

public class PipelineAssembler {

    // array of factories for building the local runtime pipeline
    private final RecordDescriptor pipelineInputRecordDescriptor;
    private final RecordDescriptor pipelineOutputRecordDescriptor;

    private final int inputArity;
    private final int outputArity;
    private final AlgebricksPipeline pipeline;
    private final Map<IPushRuntimeFactory, IPushRuntime[]> runtimeMap;
    private final boolean ignoreFailures;

    public PipelineAssembler(AlgebricksPipeline pipeline, int inputArity, int outputArity,
            RecordDescriptor pipelineInputRecordDescriptor, RecordDescriptor pipelineOutputRecordDescriptor) {
        this(pipeline, inputArity, outputArity, pipelineInputRecordDescriptor, pipelineOutputRecordDescriptor, false);
    }

    public PipelineAssembler(AlgebricksPipeline pipeline, int inputArity, int outputArity,
            RecordDescriptor pipelineInputRecordDescriptor, RecordDescriptor pipelineOutputRecordDescriptor,
            boolean ignoreFailures) {
        this.pipeline = pipeline;
        this.pipelineInputRecordDescriptor = pipelineInputRecordDescriptor;
        this.pipelineOutputRecordDescriptor = pipelineOutputRecordDescriptor;
        this.inputArity = inputArity;
        this.outputArity = outputArity;
        this.runtimeMap = new HashMap<>();
        this.ignoreFailures = ignoreFailures;
    }

    public IFrameWriter assemblePipeline(IFrameWriter writer, IHyracksTaskContext ctx) throws HyracksDataException {
        return assemblePipeline(writer, ctx, new HashMap<>());
    }

    public IFrameWriter assemblePipeline(IFrameWriter writer, IHyracksTaskContext ctx,
            Map<IPushRuntimeFactory, IOperatorStats> microOpStats) throws HyracksDataException {
        return assemblePipeline(writer, ctx, microOpStats, NoOpOperatorStats.INSTANCE);
    }

    public IFrameWriter assemblePipeline(IFrameWriter writer, IHyracksTaskContext ctx,
            Map<IPushRuntimeFactory, IOperatorStats> microOpStats, IOperatorStats defaultStats)
            throws HyracksDataException {
        // should enforce protocol
        boolean enforce = ctx.getJobFlags().contains(JobFlag.ENFORCE_CONTRACT);
        boolean profile = ctx.getJobFlags().contains(JobFlag.PROFILE_RUNTIME);
        // plug the operators
        IFrameWriter start = writer;// this.writer;
        IPushRuntimeFactory[] runtimeFactories = pipeline.getRuntimeFactories();
        RecordDescriptor[] recordDescriptors = pipeline.getRecordDescriptors();
        for (int i = runtimeFactories.length - 1; i >= 0; i--) {
            start = (enforce && !profile) ? EnforceFrameWriter.enforce(start) : start;
            if (profile && !(start instanceof ITimedWriter)) {
                start = new ProfiledFrameWriter(start);
            }
            IPushRuntimeFactory runtimeFactory = runtimeFactories[i];
            IPushRuntime[] newRuntimes = runtimeFactory.createPushRuntime(ctx);
            IOperatorStats runtimeStats = microOpStats.getOrDefault(runtimeFactory, defaultStats);
            for (int j = 0; j < newRuntimes.length; j++) {
                if (newRuntimes[j] instanceof IIntrospectingOperator) {
                    ((IIntrospectingOperator) newRuntimes[j]).setOperatorStats(runtimeStats);
                }
                //ETS is wrapped externally, and doesn't need the micro-op wrapper since it isn't a pipeline
                //we also want to avoid any instances of NoOp stats in the pipeline that snuck in somehow
                boolean shouldProfile = profile && !(runtimeFactory instanceof EmptyTupleSourceRuntimeFactory)
                        && microOpStats.containsKey(runtimeFactory);
                if (shouldProfile) {
                    IProfiledPushRuntime profiled;
                    if (runtimeFactory instanceof NestedTupleSourceRuntimeFactory) {
                        profiled = new NestedTupleSourceRuntimeFactory.ProfiledNestedTupleSourceRuntime(
                                (INestedTupleSourceRuntime) newRuntimes[j], microOpStats.get(runtimeFactory), true);
                    } else if (j == 0) {
                        profiled = (IProfiledPushRuntime) ProfiledPushRuntime.time(newRuntimes[j],
                                microOpStats.get(runtimeFactory));
                    } else {
                        profiled = (IProfiledPushRuntime) ProfiledPushRuntime.time(newRuntimes[j],
                                microOpStats.get(runtimeFactory), false);
                    }
                    newRuntimes[j] = profiled;
                } else if (enforce && !profile) {
                    newRuntimes[j] = EnforcePushRuntime.enforce(newRuntimes[j]);
                }
                if (i == runtimeFactories.length - 1) {
                    if (outputArity == 1) {
                        newRuntimes[j].setOutputFrameWriter(0, start, pipelineOutputRecordDescriptor);
                    }
                } else {
                    newRuntimes[j].setOutputFrameWriter(0, start, recordDescriptors[i]);
                }
                if (newRuntimes[j] instanceof AbstractOneInputOneOutputOneFramePushRuntime) {
                    ((AbstractOneInputOneOutputOneFramePushRuntime) newRuntimes[j]).setIgnoreFailures(ignoreFailures);
                }
            }
            runtimeMap.put(runtimeFactory, newRuntimes);

            IPushRuntime newRuntime = newRuntimes[0];
            if (i > 0) {
                newRuntime.setInputRecordDescriptor(0, recordDescriptors[i - 1]);
            } else if (inputArity > 0) {
                newRuntime.setInputRecordDescriptor(0, pipelineInputRecordDescriptor);
            }
            start = newRuntime;
        }
        return start;
    }

    public IPushRuntime[] getPushRuntime(IPushRuntimeFactory runtimeFactory) {
        return runtimeMap.get(runtimeFactory);
    }

    public Collection<IPushRuntime[]> getAllPushRuntimes() {
        return runtimeMap.values();
    }

    public List<IProfiledPushRuntime> getProfiledPushRuntimes() {
        return filterProfiledRt(runtimeMap);
    }

    private static List<IProfiledPushRuntime> filterProfiledRt(Map<IPushRuntimeFactory, IPushRuntime[]> runtimeMap) {
        return runtimeMap.values().stream().flatMap(Arrays::stream).filter(f -> f instanceof IProfiledPushRuntime)
                .map(f -> (IProfiledPushRuntime) f).collect(Collectors.toList());
    }

    public static IFrameWriter assemblePipeline(AlgebricksPipeline subplan, IFrameWriter writer,
            IHyracksTaskContext ctx, Map<IPushRuntimeFactory, IPushRuntime> outRuntimeMap) throws HyracksDataException {
        return assemblePipeline(subplan, writer, ctx, outRuntimeMap, Collections.emptyMap()).getLeft();
    }

    //TODO: refactoring is needed
    public static Pair<IFrameWriter, List<IProfiledPushRuntime>> assemblePipeline(AlgebricksPipeline subplan,
            IFrameWriter writer, IHyracksTaskContext ctx, Map<IPushRuntimeFactory, IPushRuntime> outRuntimeMap,
            Map<IPushRuntimeFactory, IOperatorStats> microOpStats) throws HyracksDataException {
        return assemblePipeline(subplan, writer, ctx, outRuntimeMap, microOpStats, NoOpOperatorStats.INSTANCE);
    }

    public static Pair<IFrameWriter, List<IProfiledPushRuntime>> assemblePipeline(AlgebricksPipeline subplan,
            IFrameWriter writer, IHyracksTaskContext ctx, Map<IPushRuntimeFactory, IPushRuntime> outRuntimeMap,
            Map<IPushRuntimeFactory, IOperatorStats> microOpStats, IOperatorStats defaultStats)
            throws HyracksDataException {
        // should enforce protocol
        boolean enforce = ctx.getJobFlags().contains(JobFlag.ENFORCE_CONTRACT);
        boolean profile = profiling(ctx);
        Map<IPushRuntimeFactory, IPushRuntime[]> runtimeMap = Collections.emptyMap();
        if (profile) {
            runtimeMap = new HashMap<>();
        }
        // plug the operators
        IFrameWriter start = writer;
        IPushRuntimeFactory[] runtimeFactories = subplan.getRuntimeFactories();
        RecordDescriptor[] recordDescriptors = subplan.getRecordDescriptors();
        for (int i = runtimeFactories.length - 1; i >= 0; i--) {
            start = (enforce && !profile) ? EnforceFrameWriter.enforce(start) : start;
            IPushRuntimeFactory runtimeFactory = runtimeFactories[i];
            IPushRuntime[] newRuntimes = runtimeFactory.createPushRuntime(ctx);
            IOperatorStats runtimeStats = microOpStats.getOrDefault(runtimeFactory, defaultStats);
            for (int j = 0; j < newRuntimes.length; j++) {
                if (newRuntimes[j] instanceof IIntrospectingOperator) {
                    ((IIntrospectingOperator) newRuntimes[j]).setOperatorStats(runtimeStats);
                }
            }
            if (profile) {
                for (int j = 0; j < newRuntimes.length; j++) {
                    //ETS is wrapped externally, and doesn't need the micro-op wrapper since it isn't a pipeline
                    //we also want to avoid any instances of NoOp stats in the pipeline that snuck in somehow
                    boolean shouldProfile = !(runtimeFactory instanceof EmptyTupleSourceRuntimeFactory)
                            && microOpStats.containsKey(runtimeFactory);
                    if (shouldProfile) {
                        IProfiledPushRuntime profiled;
                        if (runtimeFactory instanceof NestedTupleSourceRuntimeFactory) {
                            profiled = new NestedTupleSourceRuntimeFactory.ProfiledNestedTupleSourceRuntime(
                                    (INestedTupleSourceRuntime) newRuntimes[j], microOpStats.get(runtimeFactory), true);
                        } else if (j == 0) {
                            profiled = (IProfiledPushRuntime) ProfiledPushRuntime.time(newRuntimes[j],
                                    microOpStats.get(runtimeFactory));
                        } else {
                            profiled = (IProfiledPushRuntime) ProfiledPushRuntime.time(newRuntimes[j],
                                    microOpStats.get(runtimeFactory), false);
                        }
                        newRuntimes[j] = profiled;
                    }
                    newRuntimes[j].setOutputFrameWriter(0, start, recordDescriptors[i]);
                }
                runtimeMap.put(runtimeFactory, newRuntimes);
            }
            IPushRuntime newRuntime = newRuntimes[0];
            newRuntime.setOutputFrameWriter(0, start, recordDescriptors[i]);
            if (i > 0) {
                newRuntime.setInputRecordDescriptor(0, recordDescriptors[i - 1]);
            } else {
                // the nts has the same input and output rec. desc.
                newRuntime.setInputRecordDescriptor(0, recordDescriptors[0]);
            }
            if (outRuntimeMap != null) {
                outRuntimeMap.put(runtimeFactory, newRuntimes[0]);
            }
            start = newRuntime;
        }
        if (profile) {
            return Pair.of(start, filterProfiledRt(runtimeMap));
        } else {
            return Pair.of(start, Collections.emptyList());
        }
    }

    public static IPushRuntime linkPipeline(AlgebricksPipeline pipeline, PipelineAssembler[] pipelineAssemblers,
            int pipelineAssemblersCount) throws HyracksDataException {
        IPushRuntimeFactory[] outputRuntimeFactories = pipeline.getOutputRuntimeFactories();
        if (outputRuntimeFactories == null || outputRuntimeFactories.length != 1) {
            throw HyracksDataException.create(ErrorCode.ILLEGAL_STATE, "No output runtime factories found.");
        }
        IPushRuntimeFactory outRuntimeFactory = outputRuntimeFactories[0];
        int outputPosition = pipeline.getOutputPositions()[0];
        for (int i = 0; i < pipelineAssemblersCount; i++) {
            IPushRuntime[] p = pipelineAssemblers[i].getPushRuntime(outRuntimeFactory);
            if (p != null) {
                return p[outputPosition];
            }
        }
        return null;
    }
}
