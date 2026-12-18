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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.hyracks.algebricks.runtime.base.AlgebricksPipeline;
import org.apache.hyracks.algebricks.runtime.base.IProfiledPushRuntime;
import org.apache.hyracks.algebricks.runtime.base.IPushRuntimeFactory;
import org.apache.hyracks.api.comm.IFrameWriter;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.IOperatorNodePushable;
import org.apache.hyracks.api.dataflow.ITimedWriter;
import org.apache.hyracks.api.dataflow.value.IRecordDescriptorProvider;
import org.apache.hyracks.api.dataflow.value.RecordDescriptor;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.IOperatorDescriptorRegistry;
import org.apache.hyracks.api.job.JobFlag;
import org.apache.hyracks.api.job.profiling.IOperatorStats;
import org.apache.hyracks.api.job.profiling.NoOpOperatorStats;
import org.apache.hyracks.api.job.profiling.OperatorStats;
import org.apache.hyracks.api.util.InvokeUtil;
import org.apache.hyracks.dataflow.std.base.AbstractSingleActivityOperatorDescriptor;
import org.apache.hyracks.dataflow.std.base.AbstractUnaryInputUnaryOutputIntrospectingOperatorNodePushable;
import org.apache.hyracks.dataflow.std.base.AbstractUnaryOutputSourceOperatorNodePushable;

import com.fasterxml.jackson.databind.node.ObjectNode;

public class AlgebricksMetaOperatorDescriptor extends AbstractSingleActivityOperatorDescriptor {

    private static final long serialVersionUID = 3L;

    // array of factories for building the local runtime pipeline
    private final AlgebricksPipeline pipeline;

    public AlgebricksMetaOperatorDescriptor(IOperatorDescriptorRegistry spec, int inputArity, int outputArity,
            IPushRuntimeFactory[] runtimeFactories, RecordDescriptor[] internalRecordDescriptors) {
        this(spec, inputArity, outputArity, runtimeFactories, internalRecordDescriptors, null, null);
    }

    public AlgebricksMetaOperatorDescriptor(IOperatorDescriptorRegistry spec, int inputArity, int outputArity,
            IPushRuntimeFactory[] runtimeFactories, RecordDescriptor[] internalRecordDescriptors,
            IPushRuntimeFactory[] outputRuntimeFactories, int[] outputPositions) {
        super(spec, inputArity, outputArity);
        if (outputArity == 1) {
            this.outRecDescs[0] = internalRecordDescriptors[internalRecordDescriptors.length - 1];
        }
        this.pipeline = new AlgebricksPipeline(runtimeFactories, internalRecordDescriptors, outputRuntimeFactories,
                outputPositions);
    }

    public AlgebricksPipeline getPipeline() {
        return pipeline;
    }

    @Override
    public ObjectNode toJSON() {
        ObjectNode json = super.toJSON();
        json.put("micro-operators", Arrays.toString(pipeline.getRuntimeFactories()));
        return json;
    }

    @Override
    public String toString() {
        return "AlgebricksMeta " + Arrays.toString(pipeline.getRuntimeFactories());
    }

    @Override
    public IOperatorNodePushable createPushRuntime(final IHyracksTaskContext ctx,
            final IRecordDescriptorProvider recordDescProvider, int partition, int nPartitions) {
        if (inputArity == 0) {
            return new SourcePushRuntime(ctx);
        } else {
            return createOneInputOneOutputPushRuntime(ctx, recordDescProvider);
        }
    }

    private static String makeStatName(String base, String name, String subIds) {
        StringBuilder sb = new StringBuilder();
        sb.append(base).append(subIds);
        String[] ids = subIds.split("\\.");
        if (ids.length >= 2) {
            sb.append(" - Subplan ");
        } else {
            sb.append(" - MicroOp ");
        }
        sb.append(name);
        return sb.toString();
    }

    private static IOperatorStats makeStatForRuntimeFact(IPushRuntimeFactory factory, String base, String name,
            String subIds) {
        return new OperatorStats(makeStatName(base, UUID.randomUUID().toString(), subIds), name + subIds);
    }

    public static Map<IPushRuntimeFactory, IOperatorStats> makeMicroOpStats(AlgebricksPipeline pipe,
            IOperatorStats outerStats) {
        return makeMicroOpStats(pipe, outerStats, "");
    }

    public static Map<IPushRuntimeFactory, IOperatorStats> makeMicroOpStats(AlgebricksPipeline pipe,
            IOperatorStats outerStats, String subId) {
        if (outerStats.getName().equals(NoOpOperatorStats.NOOP_NAME)) {
            return Collections.emptyMap();
        }
        Map<IPushRuntimeFactory, IOperatorStats> microOpStats = new HashMap<>();
        String baseName = outerStats.getName().split(" - ")[0];
        String baseId = outerStats.getOperatorId();
        List<SubplanRuntimeFactory> subPlans = new ArrayList<>();
        traverseFactories(pipe, baseName, baseId, subId, microOpStats, subPlans);
        for (SubplanRuntimeFactory sub : subPlans) {
            sub.setStats(microOpStats);
        }
        return microOpStats;
    }

    private static void traverseFactories(AlgebricksPipeline pipe, String baseName, String baseId, String subId,
            Map<IPushRuntimeFactory, IOperatorStats> microOpStats, List<SubplanRuntimeFactory> subPlans) {
        for (int i = 0; i < pipe.getRuntimeFactories().length; i++) {
            IPushRuntimeFactory fact = pipe.getRuntimeFactories()[i];
            //TODO: don't use instanceof
            if (fact instanceof SubplanRuntimeFactory) {
                SubplanRuntimeFactory subplanFact = (SubplanRuntimeFactory) fact;
                subPlans.add(subplanFact);
                List<AlgebricksPipeline> pipelines = subplanFact.getPipelines();
                for (AlgebricksPipeline p : pipelines) {
                    traverseFactories(p, baseName, baseId, subId + "." + i + "." + pipelines.indexOf(p), microOpStats,
                            subPlans);
                }
            } else {
                microOpStats.put(fact, makeStatForRuntimeFact(fact, baseName, baseId, subId + "." + i));
            }
        }

    }

    private class SourcePushRuntime extends AbstractUnaryOutputSourceOperatorNodePushable {
        private final IHyracksTaskContext ctx;
        private IOperatorStats stats = NoOpOperatorStats.INSTANCE;

        SourcePushRuntime(IHyracksTaskContext ctx) {
            this.ctx = ctx;
        }

        @Override
        public void setOperatorStats(IOperatorStats stats) {
            this.stats = stats != null ? stats : NoOpOperatorStats.INSTANCE;
        }

        @Override
        public void initialize() throws HyracksDataException {
            IFrameWriter startOfPipeline;
            RecordDescriptor pipelineOutputRecordDescriptor =
                    outputArity > 0 ? AlgebricksMetaOperatorDescriptor.this.outRecDescs[0] : null;
            PipelineAssembler pa =
                    new PipelineAssembler(pipeline, inputArity, outputArity, null, pipelineOutputRecordDescriptor);
            startOfPipeline = pa.assemblePipeline(writer, ctx, new HashMap<>(), stats);
            Exception exception = null;
            try {
                startOfPipeline.open();
            } catch (Exception e) {
                exception = e;
            } finally {
                if (exception != null) {
                    exception = InvokeUtil.tryUninterruptibleWithCleanups(exception, startOfPipeline::fail,
                            startOfPipeline::close);
                } else {
                    exception = InvokeUtil.runUninterruptible(exception, startOfPipeline::close);
                }
            }
            if (exception != null) {
                throw HyracksDataException.create(exception);
            }
        }

        @Override
        public String getDisplayName() {
            return "Empty Tuple Source";
        }

    }

    private IOperatorNodePushable createOneInputOneOutputPushRuntime(final IHyracksTaskContext ctx,
            final IRecordDescriptorProvider recordDescProvider) {
        return new AbstractUnaryInputUnaryOutputIntrospectingOperatorNodePushable() {

            private IFrameWriter startOfPipeline;
            private boolean opened = false;
            private IOperatorStats parentStats = NoOpOperatorStats.INSTANCE;
            private IOperatorStats operatorStats = NoOpOperatorStats.INSTANCE;
            private Map<IPushRuntimeFactory, IOperatorStats> microOpStats = new HashMap<>();
            private List<IProfiledPushRuntime> profiledPushRuntimes = Collections.emptyList();

            @Override
            public void setOperatorStats(IOperatorStats stats) {
                this.operatorStats = stats != null ? stats : NoOpOperatorStats.INSTANCE;
            }

            public void open() throws HyracksDataException {
                if (startOfPipeline == null) {
                    RecordDescriptor pipelineOutputRecordDescriptor =
                            outputArity > 0 ? AlgebricksMetaOperatorDescriptor.this.outRecDescs[0] : null;
                    RecordDescriptor pipelineInputRecordDescriptor = recordDescProvider
                            .getInputRecordDescriptor(AlgebricksMetaOperatorDescriptor.this.getActivityId(), 0);
                    PipelineAssembler assembler = new PipelineAssembler(pipeline, inputArity, outputArity,
                            pipelineInputRecordDescriptor, pipelineOutputRecordDescriptor);
                    startOfPipeline = assembler.assemblePipeline(writer, ctx, microOpStats, operatorStats);
                    if (ctx.getJobFlags().contains(JobFlag.PROFILE_RUNTIME)) {
                        profiledPushRuntimes = assembler.getProfiledPushRuntimes();
                    }
                }
                opened = true;
                startOfPipeline.open();
            }

            @Override
            public void nextFrame(ByteBuffer buffer) throws HyracksDataException {
                startOfPipeline.nextFrame(buffer);
            }

            @Override
            public void close() throws HyracksDataException {
                if (opened) {
                    startOfPipeline.close();
                }
            }

            @Override
            public void fail() throws HyracksDataException {
                if (opened) {
                    startOfPipeline.fail();
                }
            }

            @Override
            public void flush() throws HyracksDataException {
                startOfPipeline.flush();
            }

            @Override
            public void deinitialize() throws HyracksDataException {
                super.deinitialize();
                if (profiling(ctx)) {
                    profiledPushRuntimes.forEach(IProfiledPushRuntime::computeTimings);
                }
            }

            @Override
            public String toString() {
                return AlgebricksMetaOperatorDescriptor.this.toString();
            }

            @Override
            public void addStats(IOperatorStats stats) throws HyracksDataException {
                microOpStats = makeMicroOpStats(pipeline, stats);
                for (IOperatorStats stat : microOpStats.values()) {
                    ctx.getStatsCollector().add(stat);
                }
            }

            @Override
            public void setInputStats(IOperatorStats stats) {
                parentStats = stats;
            }

            @Override
            public long getTotalTime() {
                return startOfPipeline instanceof ITimedWriter ? ((ITimedWriter) startOfPipeline).getTotalTime() : 0;
            }

            @Override
            public IOperatorStats getStats() {
                IPushRuntimeFactory[] facts = pipeline.getRuntimeFactories();
                return microOpStats.getOrDefault(facts[facts.length - 1], NoOpOperatorStats.INSTANCE);
            }
        };
    }
}
