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
package org.apache.hyracks.algebricks.core.algebra.prettyprint;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.common.exceptions.NotImplementedException;
import org.apache.hyracks.algebricks.common.utils.Triple;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalPlan;
import org.apache.hyracks.algebricks.core.algebra.base.IPhysicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.base.PhysicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.expressions.IAlgebricksConstantValue;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractBinaryJoinOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractOperatorWithNestedPlans;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractUnnestMapOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractUnnestNonMapOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AggregateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AssignOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ClusterByOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.DataSourceScanOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.DelegateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.DistinctOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.DistributeResultOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.EmptyTupleSourceOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ExchangeOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ForwardOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.GroupByOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.IndexInsertDeleteUpsertOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.InnerJoinOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.InsertDeleteUpsertOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.InsertDeleteUpsertOperator.Kind;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.IntersectOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.KMeansStageOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.LeftOuterJoinOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.LeftOuterUnnestMapOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.LeftOuterUnnestOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.LimitOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.MaterializeOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.NestedTupleSourceOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.OrderOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ProjectOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ReplicateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.RunningAggregateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.ScriptOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SelectOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SinkOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SplitOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SubplanOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SwitchOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.TokenizeOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.UnionAllOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.UnnestMapOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.UnnestOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.WindowOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.WriteOperator;
import org.apache.hyracks.api.dataflow.OperatorDescriptorId;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.util.StorageUtil;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.util.DefaultIndenter;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

public class LogicalOperatorPrettyPrintVisitorJson extends AbstractLogicalOperatorPrettyPrintVisitor<Void>
        implements IPlanPrettyPrinter {

    private static final JsonFactory JSON_FACTORY = new JsonFactory();
    private static final DefaultIndenter OBJECT_INDENT = new DefaultIndenter("   ", DefaultIndenter.SYS_LF);
    private static final String OPERATOR_FIELD = "operator";
    private static final String VARIABLES_FIELD = "variables";
    private static final String PROJECT_VARIABLES_FIELD = "project-variables";
    // printing using the "expressions" field has to be an array of strings of the form ["str1", "str2", ...]
    private static final String EXPRESSIONS_FIELD = "expressions";
    private static final String EXPRESSION_FIELD = "expression";
    private static final String CONDITION_FIELD = "condition";
    private static final String MISSING_VALUE_FIELD = "missing-value";
    private static final String OPTIMIZER_ESTIMATES = "optimizer-estimates";

    private static final String MIN_TIME = "min-time";

    private static final String MAX_TIME = "max-time";

    private static final String MIN_CARDINALITY = "min-cardinality";

    private static final String MAX_CARDINALITY = "max-cardinality";

    private static final String TOTAL_CARDINALITY = "total-cardinality";

    private static final String MIN_TUPLE_SIZE = "min-tuple-size";

    private static final String MAX_TUPLE_SIZE = "max-tuple-size";

    private static final String AVG_TUPLE_SIZE = "avg-tuple-size";

    private static final String FRAME_COUNT = "frame-count";

    private static final String TUPLE_BYTES = "tuple-bytes";

    private static final String BYTES_WRITTEN = "bytes-written";

    private static final String BYTES_READ = "bytes-read";

    private static final String AVG_TUPLES_PER_FRAME = "avg-tuples-per-frame";
    private static final String NAME = "name";
    private static final String ID = "id";
    private static final String RUNTIME_ID = "runtime-id";

    private static final String JOBLETS = "joblets";
    private static final String CDID = "CDID";
    private static final String ANID_START = "ANID:";
    private final Map<AbstractLogicalOperator, String> operatorIdentity = new HashMap<>();
    private Map<Object, String> log2odid = Collections.emptyMap();
    private Map<String, OperatorProfile> profile = Collections.emptyMap();

    private final IdCounter idCounter = new IdCounter();
    private final JsonGenerator jsonGenerator;

    LogicalOperatorPrettyPrintVisitorJson() {
        super(new LogicalExpressionPrettyPrintVisitor<>());
        DefaultPrettyPrinter prettyPrinter = new DefaultPrettyPrinter(DefaultIndenter.SYS_LF);
        prettyPrinter.indentObjectsWith(OBJECT_INDENT);
        try {
            jsonGenerator = JSON_FACTORY.createGenerator(buffer).setPrettyPrinter(prettyPrinter);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private class IdCounter {
        private int id;
        private final Deque<Integer> prefix;

        private IdCounter() {
            prefix = new LinkedList<>();
            prefix.add(1);
            this.id = 0;
        }

        private void previousPrefix() {
            this.id = prefix.removeLast();
        }

        private void nextPrefix() {
            prefix.add(this.id);
            this.id = 0;
        }

        private String printOperatorId(AbstractLogicalOperator op) {
            String stringPrefix = "";
            Object[] values = this.prefix.toArray();
            for (Object val : values) {
                stringPrefix = stringPrefix.isEmpty() ? val.toString() : stringPrefix + "." + val.toString();
            }
            if (!operatorIdentity.containsKey(op)) {
                String opId = stringPrefix.isEmpty() ? "" + (++id) : stringPrefix + "." + (++id);
                operatorIdentity.put(op, opId);
            }
            return operatorIdentity.get(op);
        }
    }

    private static class ExtendedActivityId {
        private final OperatorDescriptorId odId;
        private final int id;
        private final int microId;
        private final int[] subIds;

        ExtendedActivityId(String str) {
            if (str.startsWith(ANID_START)) {
                str = str.substring(5);
                int idIdx = str.lastIndexOf(':');
                this.odId = OperatorDescriptorId.parse(str.substring(0, idIdx));
                String[] parts = str.substring(idIdx + 1).split("\\.");
                this.id = Integer.parseInt(parts[0]);
                if (parts.length >= 2) {
                    this.microId = Integer.parseInt(parts[1]);
                } else {
                    this.microId = -1;
                }
                if (parts.length >= 3) {
                    subIds = new int[parts.length - 2];
                    for (int i = 2, j = 0; j < subIds.length; i++, j++) {
                        subIds[j] = Integer.parseInt(parts[i]);
                    }
                } else {
                    subIds = new int[] {};
                }
            } else {
                throw new IllegalArgumentException("Unable to parse: " + str);
            }
        }

        @Override
        public int hashCode() {
            return Objects.hash(values());
        }

        @Override
        public boolean equals(Object o) {
            return (o instanceof ExtendedActivityId) && Objects.equals(((ExtendedActivityId) o).values(), values());
        }

        private List<?> values() {
            List<?> ids = List.of(odId, id, microId);
            List<?> subIdList = Arrays.asList(subIds);
            return Stream.concat(ids.stream(), subIdList.stream()).toList();
        }

        @Override
        public String toString() {
            return "ANID:" + odId + ":" + id + "." + getLocalId();
        }

        private String getActivityAndLocalId() {
            return "ANID:" + id + (!getLocalId().isEmpty() ? "." + getLocalId() : "");
        }

        private void catenateId(StringBuilder sb, int i) {
            if (sb.isEmpty()) {
                sb.append(i);
                return;
            }
            sb.append(".");
            sb.append(i);
        }

        private String getLocalId() {
            StringBuilder sb = new StringBuilder();
            if (microId > 0) {
                catenateId(sb, microId);
            }
            for (int subId : subIds) {
                catenateId(sb, subId);
            }
            return sb.toString();
        }
    }

    private static class MinMax<T extends Comparable<T>> {
        T min;
        T max;

        public MinMax(T initial) {
            this.min = initial;
            this.max = initial;
        }

        public void update(T val) {
            min = min.compareTo(val) > 0 ? val : min;
            max = max.compareTo(val) < 0 ? val : max;
        }

    }

    private static class WeightedAvg {
        private long totalCard = 0;
        private double weightedSum = 0.0;
        private double avg = 0.0;

        public void update(double val, long card) {
            weightedSum += val * card;
            totalCard += card;
            avg = totalCard > 0 ? weightedSum / totalCard : 0.0;
        }

    }

    private static class OperatorProfile {

        Map<String, String> activityNames;
        Map<String, MinMax<Double>> activityTimes;
        Map<String, MinMax<Long>> activityCards;
        Map<String, Long> activityCardTotal;
        Map<String, MinMax<Long>> activityTupleSizes;
        Map<String, WeightedAvg> activityAvgTupleSizes;
        Map<String, Long> activityFrameCountTotal;
        Map<String, WeightedAvg> activityAvgTuplesPerFrame;
        Map<String, Long> activityTupleBytes;
        Map<String, Long> activityBytesWritten;
        Map<String, Long> activityBytesRead;

        OperatorProfile() {
            activityNames = new HashMap<>();
            activityTimes = new HashMap<>();
            activityCards = new HashMap<>();
            activityCardTotal = new HashMap<>();
            activityTupleSizes = new HashMap<>();
            activityAvgTupleSizes = new HashMap<>();
            activityFrameCountTotal = new HashMap<>();
            activityAvgTuplesPerFrame = new HashMap<>();
            activityTupleBytes = new HashMap<>();
            activityBytesWritten = new HashMap<>();
            activityBytesRead = new HashMap<>();
        }

        void updateOperator(String extendedOpId, String name, double time, long cardinality, long minSize, long maxSize,
                double avgSize, long frameCount, double avgTuples, long tupleBytes) {
            updateOperator(extendedOpId, name, time, cardinality);
            updateMinMax(minSize, extendedOpId, activityTupleSizes);
            updateMinMax(maxSize, extendedOpId, activityTupleSizes);
            updateAverage(avgSize, cardinality, extendedOpId, activityAvgTupleSizes);
            activityFrameCountTotal.compute(extendedOpId,
                    (id, calls) -> calls == null ? frameCount : calls + frameCount);
            updateAverage(avgTuples, cardinality, extendedOpId, activityAvgTuplesPerFrame);
            activityTupleBytes.compute(extendedOpId, (id, bytes) -> bytes == null ? tupleBytes : bytes + tupleBytes);
        }

        void updateOperator(String extendedOpId, String name, double time, long cardinality) {
            updateOperator(extendedOpId, name, time);
            updateMinMax(cardinality, extendedOpId, activityCards);
            activityCardTotal.compute(extendedOpId, (id, total) -> total == null ? cardinality : total + cardinality);
        }

        void updateOperator(String extendedOpId, String name, double time) {
            activityNames.put(extendedOpId, name);
            updateMinMax(time, extendedOpId, activityTimes);
        }

        void updateBytesWritten(String extendedOpId, long bytes) {
            activityBytesWritten.compute(extendedOpId, (id, total) -> total == null ? bytes : total + bytes);
        }

        void updateBytesRead(String extendedOpId, long bytes) {
            activityBytesRead.compute(extendedOpId, (id, total) -> total == null ? bytes : total + bytes);
        }

        private <T extends Comparable<T>> void updateMinMax(T comp, String id, Map<String, MinMax<T>> opMap) {
            MinMax<T> stat = opMap.computeIfAbsent(id, i -> new MinMax<>(comp));
            stat.update(comp);
        }

        private void updateAverage(double avg, long card, String id, Map<String, WeightedAvg> opMap) {
            WeightedAvg stat = opMap.computeIfAbsent(id, i -> new WeightedAvg());
            stat.update(avg, card);
        }
    }

    private Pair<ExtendedActivityId, String> splitAcId(String name) {
        String[] parts = name.split(" - ");
        return Pair.of(new ExtendedActivityId(parts[0]), parts[1]);
    }

    Map<String, OperatorProfile> processProfile(ObjectNode profile) {
        Map<String, OperatorProfile> profiledOps = new HashMap<>();
        for (JsonNode joblet : profile.get(JOBLETS)) {
            for (JsonNode task : joblet.get("tasks")) {
                for (JsonNode counters : task.get("counters")) {
                    if (counters.get(RUNTIME_ID).asText().contains(CDID)) {
                        continue;
                    }
                    OperatorProfile info =
                            profiledOps.computeIfAbsent(counters.get(RUNTIME_ID).asText(), i -> new OperatorProfile());
                    Pair<ExtendedActivityId, String> identities = splitAcId(counters.get(NAME).asText());
                    JsonNode card = counters.get("cardinality-out");
                    JsonNode minTupleSz = counters.get("min-tuple-size");
                    JsonNode maxTupleSz = counters.get("max-tuple-size");
                    JsonNode avgTupleSz = counters.get("avg-tuple-size");
                    JsonNode tupleBytes = counters.get("tuple-bytes");
                    JsonNode framesProcessedNode = counters.get("frames-processed");
                    JsonNode avgTuplesPerFrameNode = counters.get("avg-tuples-per-frame");
                    if (card != null && minTupleSz != null && maxTupleSz != null && avgTupleSz != null
                            && framesProcessedNode != null && avgTuplesPerFrameNode != null && tupleBytes != null) {
                        info.updateOperator(identities.getLeft().getActivityAndLocalId(), identities.getRight(),
                                counters.get("run-time").asDouble(), card.asLong(), minTupleSz.asLong(),
                                maxTupleSz.asLong(), avgTupleSz.asDouble(), framesProcessedNode.asLong(),
                                avgTuplesPerFrameNode.asDouble(), tupleBytes.asLong());
                    } else {
                        info.updateOperator(identities.getLeft().getActivityAndLocalId(), identities.getRight(),
                                counters.get("run-time").asDouble());
                    }
                    JsonNode bytesWritten = counters.get("bytes-written");
                    if (bytesWritten != null) {
                        info.updateBytesWritten(identities.getLeft().getActivityAndLocalId(), bytesWritten.asLong());
                    }
                    JsonNode bytesRead = counters.get("bytes-read");
                    if (bytesRead != null) {
                        info.updateBytesRead(identities.getLeft().getActivityAndLocalId(), bytesRead.asLong());
                    }
                }
                for (JsonNode partition : task.get("partition-send-profile")) {
                    String id = partition.get("partition-id").get("connector-id").asText();
                    OperatorProfile info = profiledOps.computeIfAbsent(id, i -> new OperatorProfile());
                    //TODO: connector times need to be calculated accurately, until then they won't be included
                    info.updateOperator("0", "", 0, partition.get("cardinality").asLong(0));
                }
            }
        }
        return profiledOps;
    }

    @Override
    public final IPlanPrettyPrinter reset() throws AlgebricksException {
        flushContentToWriter();
        resetState();
        operatorIdentity.clear();
        return this;
    }

    @Override
    public final IPlanPrettyPrinter printPlan(ILogicalPlan plan, boolean printOptimizerEstimates)
            throws AlgebricksException {
        printPlanImpl(plan, printOptimizerEstimates);
        flushContentToWriter();
        return this;
    }

    @Override
    public final IPlanPrettyPrinter printPlan(ILogicalPlan plan, Map<Object, String> log2phys,
            boolean printOptimizerEstimates) throws AlgebricksException {
        this.log2odid = log2phys;
        printPlanImpl(plan, printOptimizerEstimates);
        flushContentToWriter();
        return this;
    }

    @Override
    public IPlanPrettyPrinter printPlan(ILogicalPlan plan, Map<Object, String> log2phys,
            boolean printOptimizerEstimates, ObjectNode profile) throws AlgebricksException {
        this.log2odid = log2phys;
        this.profile = processProfile(profile);
        printPlanImpl(plan, printOptimizerEstimates);
        flushContentToWriter();
        return this;
    }

    @Override
    public final IPlanPrettyPrinter printOperator(AbstractLogicalOperator op, boolean printInputs,
            boolean printOptimizerEstimates) throws AlgebricksException {
        printOperatorImpl(op, printInputs, printOptimizerEstimates);
        flushContentToWriter();
        return this;
    }

    private void printPlanImpl(ILogicalPlan plan, boolean printOptimizerEstimates) throws AlgebricksException {
        try {
            boolean writeArrayOfRoots = plan.getRoots().size() > 1;
            if (writeArrayOfRoots) {
                jsonGenerator.writeStartArray();
            }
            for (Mutable<ILogicalOperator> root : plan.getRoots()) {
                printOperatorImpl((AbstractLogicalOperator) root.getValue(), true, printOptimizerEstimates);
            }
            if (writeArrayOfRoots) {
                jsonGenerator.writeEndArray();
            }
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    private void printActivityStats(Optional<MinMax<Double>> time, Optional<MinMax<Long>> card,
            Optional<Long> totalCard, Optional<MinMax<Long>> tupleSize, Optional<WeightedAvg> avgTupleSize,
            Optional<Long> frameCount, Optional<WeightedAvg> avgTuplesPerFrame, Optional<Long> tupleBytes,
            Optional<Long> bytesWritten, Optional<Long> bytesRead) throws IOException {
        if (time.isPresent()) {
            jsonGenerator.writeNumberField(MIN_TIME, time.get().min);
            jsonGenerator.writeNumberField(MAX_TIME, time.get().max);
        }
        if (card.isPresent()) {
            jsonGenerator.writeNumberField(MIN_CARDINALITY, card.get().min);
            jsonGenerator.writeNumberField(MAX_CARDINALITY, card.get().max);
        }
        if (totalCard.isPresent()) {
            jsonGenerator.writeNumberField(TOTAL_CARDINALITY, totalCard.get());
        }
        if (tupleSize.isPresent()) {
            jsonGenerator.writeNumberField(MIN_TUPLE_SIZE, tupleSize.get().min);
            jsonGenerator.writeNumberField(MAX_TUPLE_SIZE, tupleSize.get().max);
        }
        if (avgTupleSize.isPresent()) {
            jsonGenerator.writeNumberField(AVG_TUPLE_SIZE, avgTupleSize.get().avg);
        }
        if (frameCount.isPresent()) {
            jsonGenerator.writeNumberField(FRAME_COUNT, frameCount.get());
        }
        if (avgTuplesPerFrame.isPresent()) {
            jsonGenerator.writeNumberField(AVG_TUPLES_PER_FRAME, avgTuplesPerFrame.get().avg);
        }
        if (tupleBytes.isPresent()) {
            jsonGenerator.writeStringField(TUPLE_BYTES, StorageUtil.toHumanReadableSize(tupleBytes.get()));
        }
        if (bytesWritten.isPresent()) {
            jsonGenerator.writeStringField(BYTES_WRITTEN, StorageUtil.toHumanReadableSize(bytesWritten.get()));
        }
        if (bytesRead.isPresent()) {
            jsonGenerator.writeStringField(BYTES_READ, StorageUtil.toHumanReadableSize(bytesRead.get()));
        }
    }

    private void printOperatorStats(OperatorProfile info) throws IOException {
        if (info.activityTimes.size() == 1) {
            Optional<MinMax<Double>> times = info.activityTimes.values().stream().findFirst();
            Optional<MinMax<Long>> cards = info.activityCards.values().stream().findFirst();
            Optional<Long> total = info.activityCardTotal.values().stream().findFirst();
            Optional<MinMax<Long>> tupleSizes = info.activityTupleSizes.values().stream().findFirst();
            Optional<WeightedAvg> avgTupleSize = info.activityAvgTupleSizes.values().stream().findFirst();
            Optional<Long> frameCount = info.activityFrameCountTotal.values().stream().findFirst();
            Optional<WeightedAvg> avgTuplesPerFrame = info.activityAvgTuplesPerFrame.values().stream().findFirst();
            Optional<Long> tupleBytes = info.activityTupleBytes.values().stream().findFirst();
            Optional<Long> bytesSpilled = info.activityBytesWritten.values().stream().findFirst();
            Optional<Long> bytesReadFromDisk = info.activityBytesRead.values().stream().findFirst();
            printActivityStats(times, cards, total, tupleSizes, avgTupleSize, frameCount, avgTuplesPerFrame, tupleBytes,
                    bytesSpilled, bytesReadFromDisk);
        } else if (info.activityTimes.size() > 1) {
            jsonGenerator.writeArrayFieldStart("activity-stats");
            for (String acId : info.activityTimes.keySet()) {
                jsonGenerator.writeStartObject();
                String prettyName = info.activityNames.get(acId);
                if (prettyName != null) {
                    jsonGenerator.writeStringField(NAME, prettyName);
                }
                jsonGenerator.writeStringField("id", acId);
                printActivityStats(Optional.ofNullable(info.activityTimes.get(acId)),
                        Optional.ofNullable(info.activityCards.get(acId)),
                        Optional.ofNullable(info.activityCardTotal.get(acId)),
                        Optional.ofNullable(info.activityTupleSizes.get(acId)),
                        Optional.ofNullable(info.activityAvgTupleSizes.get(acId)),
                        Optional.ofNullable(info.activityFrameCountTotal.get(acId)),
                        Optional.ofNullable(info.activityAvgTuplesPerFrame.get(acId)),
                        Optional.ofNullable(info.activityTupleBytes.get(acId)),
                        Optional.ofNullable(info.activityBytesWritten.get(acId)),
                        Optional.ofNullable(info.activityBytesRead.get(acId)));
                jsonGenerator.writeEndObject();
            }
            jsonGenerator.writeEndArray();
        }
    }

    private void printOperatorImpl(AbstractLogicalOperator op, boolean printInputs, boolean printOptimizerEstimates)
            throws AlgebricksException {
        try {
            jsonGenerator.writeStartObject();
            op.accept(this, null);
            jsonGenerator.writeStringField("operatorId", idCounter.printOperatorId(op));
            String od = log2odid.get(op);
            if (od != null) {
                jsonGenerator.writeStringField(RUNTIME_ID, od);
                OperatorProfile info = profile.get(od);
                if (info != null) {
                    printOperatorStats(info);
                }
            }
            IPhysicalOperator pOp = op.getPhysicalOperator();
            if (pOp != null) {
                jsonGenerator.writeStringField("physical-operator", pOp.toString(false));
            }
            jsonGenerator.writeStringField("execution-mode", op.getExecutionMode().toString());

            generateCardCostFields(op, printOptimizerEstimates);

            List<Mutable<ILogicalOperator>> inputs = op.getInputs();
            if (printInputs && !inputs.isEmpty()) {
                printInputs(op, inputs, printOptimizerEstimates);
            }
            jsonGenerator.writeEndObject();
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    private void printInputs(AbstractLogicalOperator op, List<Mutable<ILogicalOperator>> inputs,
            boolean printOptimizerEstimates) throws IOException, AlgebricksException {
        jsonGenerator.writeArrayFieldStart("inputs");
        if (printInputsInReverse(op)) {
            for (int i = inputs.size() - 1; i >= 0; i--) {
                Mutable<ILogicalOperator> inOp = inputs.get(i);
                printOperatorImpl((AbstractLogicalOperator) inOp.getValue(), true, printOptimizerEstimates);
            }
        } else {
            for (Mutable<ILogicalOperator> inOp : inputs) {
                printOperatorImpl((AbstractLogicalOperator) inOp.getValue(), true, printOptimizerEstimates);
            }
        }
        jsonGenerator.writeEndArray();
    }

    private void generateCardCostFields(AbstractLogicalOperator op, boolean printOptimizerEstimates)
            throws AlgebricksException {
        double opCard, opDocSize, opLocalCost, opTotalCost;
        if (printOptimizerEstimates) {
            opCard = getOpCardinality(op);
            opDocSize = getOpDocSize(op);
            opLocalCost = getOpLocalCost(op);
            opTotalCost = getOpTotalCost(op);
            try {
                jsonGenerator.writeObjectFieldStart(OPTIMIZER_ESTIMATES);
                jsonGenerator.writeNumberField(CARDINALITY, opCard);
                jsonGenerator.writeNumberField(DOCSIZE, opDocSize);
                jsonGenerator.writeNumberField(OP_COST_LOCAL, opLocalCost);
                jsonGenerator.writeNumberField(OP_COST_TOTAL, opTotalCost);
                jsonGenerator.writeEndObject();
            } catch (IOException e) {
                throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
            }
        }
    }

    @Override
    public IPlanPrettyPrinter printExpression(ILogicalExpression expression) throws AlgebricksException {
        try {
            jsonGenerator.writeString(expression.accept(exprVisitor, null));
            return this;
        } catch (IOException e) {
            throw new AlgebricksException(ErrorCode.ERROR_PRINTING_PLAN, e);
        }
    }

    @Override
    public Void visitAggregateOperator(AggregateOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "aggregate");
            writeVariablesAndExpressions(op.getVariables(), op.getExpressions(), indent);
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitRunningAggregateOperator(RunningAggregateOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "running-aggregate");
            writeVariablesAndExpressions(op.getVariables(), op.getExpressions(), indent);
            if (op.isProjectPushed()) {
                writeArrayFieldOfVariables(PROJECT_VARIABLES_FIELD, op.getProjectVariables());
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitEmptyTupleSourceOperator(EmptyTupleSourceOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "empty-tuple-source");
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitGroupByOperator(GroupByOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "group-by");
            if (op.isGroupAll()) {
                jsonGenerator.writeStringField("option", "all");
            }
            if (!op.getGroupByList().isEmpty()) {
                writeArrayFieldOfVariableExpressionPairs("group-by-list", op.getGroupByList(), indent);
            }
            if (!op.getDecorList().isEmpty()) {
                writeArrayFieldOfVariableExpressionPairs("decor-list", op.getDecorList(), indent);
            }
            if (!op.getNestedPlans().isEmpty()) {
                writeNestedPlans(op, indent);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitDistinctOperator(DistinctOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "distinct");
            List<Mutable<ILogicalExpression>> expressions = op.getExpressions();
            if (!expressions.isEmpty()) {
                writeArrayFieldOfExpressions(EXPRESSIONS_FIELD, expressions, indent);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitInnerJoinOperator(InnerJoinOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "join");
            writeStringFieldExpression(CONDITION_FIELD, op.getCondition(), indent);
            writeBuildSide(op);
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitLeftOuterJoinOperator(LeftOuterJoinOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "left-outer-join");
            writeStringFieldExpression(CONDITION_FIELD, op.getCondition(), indent);
            if (op.getMissingValue().isNull()) {
                writeNullField(MISSING_VALUE_FIELD);
            }
            writeBuildSide(op);
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitNestedTupleSourceOperator(NestedTupleSourceOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "nested-tuple-source");
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitOrderOperator(OrderOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "order");
            int topK = op.getTopK();
            if (topK != -1) {
                jsonGenerator.writeStringField("topK", String.valueOf(topK));
            }
            writeArrayFieldOfOrderExprList("order-by-list", op.getOrderExpressions(), indent);
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitAssignOperator(AssignOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "assign");
            writeVariablesAndExpressions(op.getVariables(), op.getExpressions(), indent);
            if (op.isProjectPushed()) {
                writeArrayFieldOfVariables(PROJECT_VARIABLES_FIELD, op.getProjectVariables());
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitWriteOperator(WriteOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "write");

            writeStringFieldExpression("value", op.getSourceExpression(), indent);
            writeStringFieldExpression("path", op.getPathExpression(), indent);

            List<Mutable<ILogicalExpression>> partitionExpressions = op.getPartitionExpressions();
            if (!partitionExpressions.isEmpty()) {
                writeObjectFieldWithExpressions("partition-by", partitionExpressions, indent);

                List<Pair<OrderOperator.IOrder, Mutable<ILogicalExpression>>> orderExpressions =
                        op.getOrderExpressions();
                if (!orderExpressions.isEmpty()) {
                    writeArrayFieldOfOrderExprList("order-by", orderExpressions, indent);
                }

            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitDistributeResultOperator(DistributeResultOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "distribute-result");
            List<Mutable<ILogicalExpression>> expressions = op.getExpressions();
            if (!expressions.isEmpty()) {
                writeArrayFieldOfExpressions(EXPRESSIONS_FIELD, expressions, indent);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitSelectOperator(SelectOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "select");
            writeStringFieldExpression(CONDITION_FIELD, op.getCondition(), indent);
            if (op.getRetainMissingAsValue() != null) {
                LogicalVariable placeholderVar = op.getMissingPlaceholderVariable();
                IAlgebricksConstantValue retainValue = op.getRetainMissingAsValue();
                if (placeholderVar != null) {
                    jsonGenerator.writeStringField("retain-untrue-variable", String.valueOf(placeholderVar));
                }
                jsonGenerator.writeStringField("retain-untrue-value", String.valueOf(retainValue));
            }
            if (op.isProjectPushed()) {
                writeArrayFieldOfVariables(PROJECT_VARIABLES_FIELD, op.getProjectVariables());
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitProjectOperator(ProjectOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "project");
            List<LogicalVariable> variables = op.getVariables();
            if (!variables.isEmpty()) {
                writeArrayFieldOfVariables(VARIABLES_FIELD, variables);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitSubplanOperator(SubplanOperator op, Void indent) throws AlgebricksException {
        try {
            if (!op.getNestedPlans().isEmpty()) {
                jsonGenerator.writeStringField(OPERATOR_FIELD, "subplan");
                writeNestedPlans(op, indent);
            }
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
        return null;
    }

    @Override
    public Void visitUnionOperator(UnionAllOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "union");
            jsonGenerator.writeArrayFieldStart("values");
            for (Triple<LogicalVariable, LogicalVariable, LogicalVariable> v : op.getVariableMappings()) {
                jsonGenerator.writeStartArray();
                jsonGenerator.writeString(String.valueOf(v.first));
                jsonGenerator.writeString(String.valueOf(v.second));
                jsonGenerator.writeString(String.valueOf(v.third));
                jsonGenerator.writeEndArray();
            }
            jsonGenerator.writeEndArray();
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitIntersectOperator(IntersectOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "intersect");
            writeArrayFieldOfVariables("output-compare-variables", op.getOutputCompareVariables());
            if (op.hasExtraVariables()) {
                writeArrayFieldOfVariables("output-extra-variables", op.getOutputExtraVariables());
            }
            writeArrayFieldOfNestedVariablesList("input-compare-variables", op.getAllInputsCompareVariables());
            if (op.hasExtraVariables()) {
                writeArrayFieldOfNestedVariablesList("input-extra-variables", op.getAllInputsExtraVariables());
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitKMeansStageOperator(KMeansStageOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "kmeans-stage");
            jsonGenerator.writeStringField("candidate-variable", String.valueOf(op.getCandidateVariable()));
            jsonGenerator.writeStringField("vector-variable", String.valueOf(op.getVectorVariable()));
            jsonGenerator.writeStringField("pool-variable", String.valueOf(op.getPoolVariable()));
            jsonGenerator.writeNumberField("top-count", op.getTopCount());
            jsonGenerator.writeStringField("mode", op.getMode().getLabel());
            jsonGenerator.writeNumberField("seed", op.getSeed());
            jsonGenerator.writeStringField("metric", op.getMetric());
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitClusterByOperator(ClusterByOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "cluster-by");
            jsonGenerator.writeStringField("cluster-id-variable", String.valueOf(op.getClusterIdVariable()));
            jsonGenerator.writeStringField("centroid-variable", String.valueOf(op.getCentroidVariable()));
            jsonGenerator.writeStringField("members-variable", String.valueOf(op.getMembersVariable()));
            jsonGenerator.writeStringField("vector-variable", String.valueOf(op.getVectorVariable()));
            jsonGenerator.writeStringField("options", String.valueOf(op.getOptions()));
            if (!op.getDecorList().isEmpty()) {
                writeArrayFieldOfVariableExpressionPairs("decor-by", op.getDecorList(), indent);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitUnnestOperator(UnnestOperator op, Void indent) throws AlgebricksException {
        writeUnnestNonMapOperator(op, "unnest", indent);
        return null;
    }

    @Override
    public Void visitLeftOuterUnnestOperator(LeftOuterUnnestOperator op, Void indent) throws AlgebricksException {
        try {
            writeUnnestNonMapOperator(op, "outer-unnest", indent);
            if (op.getMissingValue().isNull()) {
                writeNullField(MISSING_VALUE_FIELD);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitUnnestMapOperator(UnnestMapOperator op, Void indent) throws AlgebricksException {
        try {
            writeUnnestMapOperator(op, indent, "unnest-map", null);
            writeSelectLimitInformation(op.getSelectCondition(), op.getOutputLimit(), indent);
            op.getProjectionFiltrationInfo().print(jsonGenerator);
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitLeftOuterUnnestMapOperator(LeftOuterUnnestMapOperator op, Void indent) throws AlgebricksException {
        try {
            writeUnnestMapOperator(op, indent, "left-outer-unnest-map", op.getMissingValue());
            op.getProjectionFiltrationInfo().print(jsonGenerator);
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitDataScanOperator(DataSourceScanOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "data-scan");
            List<LogicalVariable> projectVariables = op.getProjectVariables();
            if (!projectVariables.isEmpty()) {
                writeArrayFieldOfVariables("project-variables", projectVariables);
            }
            List<LogicalVariable> variables = op.getVariables();
            if (!variables.isEmpty()) {
                writeArrayFieldOfVariables(VARIABLES_FIELD, variables);
            }
            if (op.getDataSource() != null) {
                jsonGenerator.writeStringField("data-source", String.valueOf(op.getDataSource()));
            }
            writeFilterInformation(op.getMinFilterVars(), op.getMaxFilterVars());
            writeSelectLimitInformation(op.getSelectCondition(), op.getOutputLimit(), indent);
            op.getProjectionFiltrationInfo().print(jsonGenerator);
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitLimitOperator(LimitOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "limit");
            if (op.hasMaxObjects()) {
                writeStringFieldExpression("value", op.getMaxObjects(), indent);
            }
            if (op.hasOffset()) {
                writeStringFieldExpression("offset", op.getOffset().getValue(), indent);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitExchangeOperator(ExchangeOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "exchange");
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitScriptOperator(ScriptOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "script");
            List<LogicalVariable> inputVariables = op.getInputVariables();
            if (!inputVariables.isEmpty()) {
                writeArrayFieldOfVariables("in", inputVariables);
            }
            List<LogicalVariable> outputVariables = op.getOutputVariables();
            if (!outputVariables.isEmpty()) {
                writeArrayFieldOfVariables("out", outputVariables);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitReplicateOperator(ReplicateOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "replicate");
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitSplitOperator(SplitOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "split");
            writeStringFieldExpression(EXPRESSION_FIELD, op.getBranchingExpression(), indent);
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitSwitchOperator(SwitchOperator op, Void indent) throws AlgebricksException {
        // TODO (GLENN): Implement this logic
        throw new NotImplementedException();
    }

    @Override
    public Void visitMaterializeOperator(MaterializeOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "materialize");
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitInsertDeleteUpsertOperator(InsertDeleteUpsertOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, getIndexOpString(op.getOperation()));
            jsonGenerator.writeStringField("data-source", String.valueOf(op.getDataSource()));
            writeStringFieldExpression("from-record", op.getPayloadExpression(), indent);
            if (op.getAdditionalNonFilteringExpressions() != null) {
                writeObjectFieldWithExpressions("meta", op.getAdditionalNonFilteringExpressions(), indent);
            }
            writeObjectFieldWithExpressions("partitioned-by", op.getPrimaryKeyExpressions(), indent);
            if (op.getOperation() == Kind.UPSERT) {
                jsonGenerator.writeObjectFieldStart("out");
                jsonGenerator.writeStringField("record-before-upsert", String.valueOf(op.getBeforeOpRecordVar()));
                if (op.getBeforeOpAdditionalNonFilteringVars() != null) {
                    jsonGenerator.writeStringField("additional-before-upsert",
                            String.valueOf(op.getBeforeOpAdditionalNonFilteringVars()));
                }
                jsonGenerator.writeEndObject();
            }
            if (op.isBulkload()) {
                jsonGenerator.writeBooleanField("bulkload", true);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitIndexInsertDeleteUpsertOperator(IndexInsertDeleteUpsertOperator op, Void indent)
            throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, getIndexOpString(op.getOperation()));
            jsonGenerator.writeStringField("index", op.getIndexName());
            jsonGenerator.writeStringField("on", String.valueOf(op.getDataSourceIndex().getDataSource()));
            jsonGenerator.writeObjectFieldStart("from");
            if (op.getOperation() == Kind.UPSERT) {
                writeArrayFieldOfExpressions("replace", op.getPrevSecondaryKeyExprs(), indent);
                if (op.getNestedPlans().isEmpty()) {
                    writeArrayFieldOfExpressions("with", op.getSecondaryKeyExpressions(), indent);
                } else {
                    writeNestedPlans(op, indent);
                }
            } else if (op.getNestedPlans().isEmpty()) {
                writeArrayFieldOfExpressions(EXPRESSIONS_FIELD, op.getSecondaryKeyExpressions(), indent);
            } else {
                writeNestedPlans(op, indent);
            }
            jsonGenerator.writeEndObject();
            if (op.isBulkload()) {
                jsonGenerator.writeBooleanField("bulkload", true);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitTokenizeOperator(TokenizeOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "tokenize");
            writeVariablesAndExpressions(op.getTokenizeVars(), op.getSecondaryKeyExpressions(), indent);
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitForwardOperator(ForwardOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "forward");
            writeStringFieldExpression(EXPRESSION_FIELD, op.getSideDataExpression(), indent);
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitSinkOperator(SinkOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "sink");
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitDelegateOperator(DelegateOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, op.toString());
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    @Override
    public Void visitWindowOperator(WindowOperator op, Void indent) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, "window-aggregate");
            writeVariablesAndExpressions(op.getVariables(), op.getExpressions(), indent);
            List<Mutable<ILogicalExpression>> partitionExpressions = op.getPartitionExpressions();
            if (!partitionExpressions.isEmpty()) {
                writeObjectFieldWithExpressions("partition-by", partitionExpressions, indent);
            }
            List<Pair<OrderOperator.IOrder, Mutable<ILogicalExpression>>> orderExpressions = op.getOrderExpressions();
            if (!orderExpressions.isEmpty()) {
                writeArrayFieldOfOrderExprList("order-by", orderExpressions, indent);
            }
            if (op.hasNestedPlans()) {
                List<Pair<OrderOperator.IOrder, Mutable<ILogicalExpression>>> frameValueExpressions =
                        op.getFrameValueExpressions();
                if (!frameValueExpressions.isEmpty()) {
                    writeArrayFieldOfOrderExprList("frame-on", frameValueExpressions, indent);
                }
                List<Mutable<ILogicalExpression>> frameStartExpressions = op.getFrameStartExpressions();
                if (!frameStartExpressions.isEmpty()) {
                    writeObjectFieldWithExpressions("frame-start", frameStartExpressions, indent);
                }
                List<Mutable<ILogicalExpression>> frameStartValidationExpressions =
                        op.getFrameStartValidationExpressions();
                if (!frameStartValidationExpressions.isEmpty()) {
                    writeObjectFieldWithExpressions("frame-start-if", frameStartValidationExpressions, indent);
                }
                List<Mutable<ILogicalExpression>> frameEndExpressions = op.getFrameEndExpressions();
                if (!frameEndExpressions.isEmpty()) {
                    writeObjectFieldWithExpressions("frame-end", frameEndExpressions, indent);
                }
                List<Mutable<ILogicalExpression>> frameEndValidationExpressions = op.getFrameEndValidationExpressions();
                if (!frameEndValidationExpressions.isEmpty()) {
                    writeObjectFieldWithExpressions("frame-end-if", frameEndValidationExpressions, indent);
                }
                List<Mutable<ILogicalExpression>> frameExcludeExpressions = op.getFrameExcludeExpressions();
                if (!frameExcludeExpressions.isEmpty()) {
                    writeObjectFieldWithExpressions("frame-exclude", frameExcludeExpressions, indent);
                    jsonGenerator.writeStringField("frame-exclude-negation-start",
                            String.valueOf(op.getFrameExcludeNegationStartIdx()));
                }
                Mutable<ILogicalExpression> frameExcludeUnaryExpression = op.getFrameExcludeUnaryExpression();
                if (frameExcludeUnaryExpression.getValue() != null) {
                    writeStringFieldExpression("frame-exclude-unary", frameExcludeUnaryExpression, indent);
                }
                Mutable<ILogicalExpression> frameOffsetExpression = op.getFrameOffsetExpression();
                if (frameOffsetExpression.getValue() != null) {
                    writeStringFieldExpression("frame-offset", frameOffsetExpression, indent);
                }
                int frameMaxObjects = op.getFrameMaxObjects();
                if (frameMaxObjects != -1) {
                    jsonGenerator.writeStringField("frame-max-objects", String.valueOf(frameMaxObjects));
                }
                writeNestedPlans(op, indent);
            }
            return null;
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    private void writeNestedPlans(AbstractOperatorWithNestedPlans op, Void indent) throws AlgebricksException {
        try {
            idCounter.nextPrefix();
            jsonGenerator.writeArrayFieldStart("subplan");
            List<ILogicalPlan> nestedPlans = op.getNestedPlans();
            for (int i = 0, size = nestedPlans.size(); i < size; i++) {
                printPlanImpl(nestedPlans.get(i), false);
            }
            jsonGenerator.writeEndArray();
            idCounter.previousPrefix();
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    private void writeUnnestNonMapOperator(AbstractUnnestNonMapOperator op, String opName, Void indent)
            throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, opName);
            List<LogicalVariable> variables = op.getVariables();
            if (!variables.isEmpty()) {
                writeArrayFieldOfVariables(VARIABLES_FIELD, variables);
            }
            if (op.hasTimeTravel()) {
                jsonGenerator.writeStringField("time-travel", op.getTimeTravel().toString());
            }
            LogicalVariable positionalVariable = op.getPositionalVariable();
            if (positionalVariable != null) {
                jsonGenerator.writeStringField("position", String.valueOf(positionalVariable));
            }
            writeArrayFieldOfExpression(EXPRESSIONS_FIELD, op.getExpressionRef(), indent);
            if (op.isProjectPushed()) {
                writeArrayFieldOfVariables(PROJECT_VARIABLES_FIELD, op.getProjectVariables());
            }
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    private void writeUnnestMapOperator(AbstractUnnestMapOperator op, Void indent, String opName,
            IAlgebricksConstantValue leftOuterMissingValue) throws AlgebricksException {
        try {
            jsonGenerator.writeStringField(OPERATOR_FIELD, opName);
            List<LogicalVariable> variables = op.getVariables();
            if (!variables.isEmpty()) {
                writeArrayFieldOfVariables(VARIABLES_FIELD, variables);
            }
            writeArrayFieldOfExpression(EXPRESSIONS_FIELD, op.getExpressionRef(), indent);
            writeFilterInformation(op.getMinFilterVars(), op.getMaxFilterVars());
            if (leftOuterMissingValue != null && leftOuterMissingValue.isNull()) {
                writeNullField(MISSING_VALUE_FIELD);
            }
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    private void writeFilterInformation(List<LogicalVariable> minFilterVars, List<LogicalVariable> maxFilterVars)
            throws AlgebricksException {
        try {
            if (minFilterVars != null || maxFilterVars != null) {
                jsonGenerator.writeObjectFieldStart("with-filter-on");
                if (minFilterVars != null) {
                    writeArrayFieldOfVariables("min", minFilterVars);
                }
                if (maxFilterVars != null) {
                    writeArrayFieldOfVariables("max", maxFilterVars);
                }
                jsonGenerator.writeEndObject();
            }
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }

    private void writeSelectLimitInformation(Mutable<ILogicalExpression> selectCondition, long outputLimit, Void i)
            throws AlgebricksException, IOException {
        if (selectCondition != null) {
            writeStringFieldExpression(CONDITION_FIELD, selectCondition, i);
        }
        if (outputLimit >= 0) {
            jsonGenerator.writeStringField("limit", String.valueOf(outputLimit));
        }
    }

    private void writeVariablesAndExpressions(List<LogicalVariable> variables,
            List<Mutable<ILogicalExpression>> expressions, Void indent) throws IOException, AlgebricksException {
        if (!variables.isEmpty()) {
            writeArrayFieldOfVariables(VARIABLES_FIELD, variables);
        }
        if (!expressions.isEmpty()) {
            writeArrayFieldOfExpressions(EXPRESSIONS_FIELD, expressions, indent);
        }
    }

    private void writeBuildSide(AbstractBinaryJoinOperator op) throws IOException {
        if (isHashJoin(op)) {
            jsonGenerator.writeNumberField("build-side", 0);
        }
    }

    private static boolean printInputsInReverse(AbstractLogicalOperator op) {
        return isHashJoin(op);
    }

    private static boolean isHashJoin(AbstractLogicalOperator op) {
        IPhysicalOperator pOp = op.getPhysicalOperator();
        return pOp != null && (pOp.getOperatorTag() == PhysicalOperatorTag.IN_MEMORY_HASH_JOIN
                || pOp.getOperatorTag() == PhysicalOperatorTag.HYBRID_HASH_JOIN);
    }

    private String getIndexOpString(Kind opKind) {
        switch (opKind) {
            case DELETE:
                return "delete-from";
            case INSERT:
                return "insert-into";
            case UPSERT:
                return "upsert-into";
            default:
                throw new IllegalStateException();

        }
    }

    private String getOrderString(OrderOperator.IOrder order, Void indent) throws AlgebricksException {
        switch (order.getKind()) {
            case ASC:
                return "ASC";
            case DESC:
                return "DESC";
            default:
                return order.getExpressionRef().getValue().accept(exprVisitor, indent);
        }
    }

    /////////////// string fields ///////////////

    /**
     * Writes "fieldName": "expr"
     */
    private void writeStringFieldExpression(String fieldName, Mutable<ILogicalExpression> expressionRef, Void indent)
            throws AlgebricksException, IOException {
        writeStringFieldExpression(fieldName, expressionRef.getValue(), indent);
    }

    /**
     * Writes "fieldName": "expr"
     */
    private void writeStringFieldExpression(String fieldName, ILogicalExpression expression, Void indent)
            throws AlgebricksException, IOException {
        jsonGenerator.writeStringField(fieldName, expression.accept(exprVisitor, indent));
    }

    /////////////// array fields ///////////////

    /**
     * Writes "fieldName": [ "var1", "var2", ... ]
     */
    private void writeArrayFieldOfVariables(String fieldName, List<LogicalVariable> variables) throws IOException {
        jsonGenerator.writeArrayFieldStart(fieldName);
        for (int i = 0, size = variables.size(); i < size; i++) {
            jsonGenerator.writeString(String.valueOf(variables.get(i)));
        }
        jsonGenerator.writeEndArray();
    }

    /**
     * Writes "fieldName": [ ["var1", "var2", ...], ["var1", "var2", ...] ]
     */
    private void writeArrayFieldOfNestedVariablesList(String fieldName, List<List<LogicalVariable>> nestedVarList)
            throws IOException {
        jsonGenerator.writeArrayFieldStart(fieldName);
        for (int i = 0, size = nestedVarList.size(); i < size; i++) {
            List<LogicalVariable> nextList = nestedVarList.get(i);
            for (int k = 0, varSize = nextList.size(); k < varSize; k++) {
                jsonGenerator.writeString(String.valueOf(nextList.get(k)));
            }
        }
        jsonGenerator.writeEndArray();
    }

    /**
     * Writes "fieldName" : [ "expr" ]
     */
    private void writeArrayFieldOfExpression(String fieldName, Mutable<ILogicalExpression> expr, Void indent)
            throws IOException, AlgebricksException {
        jsonGenerator.writeArrayFieldStart(fieldName);
        jsonGenerator.writeString(expr.getValue().accept(exprVisitor, indent));
        jsonGenerator.writeEndArray();
    }

    /**
     * Writes "fieldName" : [ "expr1", "expr2", ...]
     */
    private void writeArrayFieldOfExpressions(String fieldName, List<Mutable<ILogicalExpression>> exprs, Void indent)
            throws IOException, AlgebricksException {
        jsonGenerator.writeArrayFieldStart(fieldName);
        for (int i = 0, size = exprs.size(); i < size; i++) {
            jsonGenerator.writeString(exprs.get(i).getValue().accept(exprVisitor, indent));
        }
        jsonGenerator.writeEndArray();
    }

    /**
     * Writes "fieldName" : [ { "variable": "var1", "expression": "expr1" }, ... ]
     */
    private void writeArrayFieldOfVariableExpressionPairs(String fieldName,
            List<Pair<LogicalVariable, Mutable<ILogicalExpression>>> varExprPairs, Void indent)
            throws AlgebricksException, IOException {
        jsonGenerator.writeArrayFieldStart(fieldName);
        for (Pair<LogicalVariable, Mutable<ILogicalExpression>> ve : varExprPairs) {
            jsonGenerator.writeStartObject();
            if (ve.getLeft() != null) {
                jsonGenerator.writeStringField("variable", ve.getLeft().toString());
            }
            writeStringFieldExpression(EXPRESSION_FIELD, ve.getRight(), indent);
            jsonGenerator.writeEndObject();
        }
        jsonGenerator.writeEndArray();
    }

    /**
     * Writes "fieldName" : [ { "order": "", "expression": "" }, ... ]
     */
    private void writeArrayFieldOfOrderExprList(String fieldName,
            List<Pair<OrderOperator.IOrder, Mutable<ILogicalExpression>>> orderList, Void indent)
            throws AlgebricksException, IOException {
        jsonGenerator.writeArrayFieldStart(fieldName);
        for (Pair<OrderOperator.IOrder, Mutable<ILogicalExpression>> p : orderList) {
            jsonGenerator.writeStartObject();
            jsonGenerator.writeStringField("order", getOrderString(p.getLeft(), indent));
            writeStringFieldExpression(EXPRESSION_FIELD, p.getRight(), indent);
            jsonGenerator.writeEndObject();
        }
        jsonGenerator.writeEndArray();
    }

    /////////////// object fields ///////////////

    /**
     * Writes "fieldName" : { "expressions": [ "expr1", "expr2", ...] }
     */
    private void writeObjectFieldWithExpressions(String fieldName, List<Mutable<ILogicalExpression>> exprs, Void indent)
            throws IOException, AlgebricksException {
        jsonGenerator.writeObjectFieldStart(fieldName);
        writeArrayFieldOfExpressions(EXPRESSIONS_FIELD, exprs, indent);
        jsonGenerator.writeEndObject();
    }

    /////////////// other fields ///////////////

    /**
     * Writes "fieldName": null
     */
    private void writeNullField(String fieldName) throws IOException {
        jsonGenerator.writeNullField(fieldName);
    }

    private void flushContentToWriter() throws AlgebricksException {
        try {
            jsonGenerator.flush();
        } catch (IOException e) {
            throw AlgebricksException.create(ErrorCode.ERROR_PRINTING_PLAN, e, String.valueOf(e));
        }
    }
}
