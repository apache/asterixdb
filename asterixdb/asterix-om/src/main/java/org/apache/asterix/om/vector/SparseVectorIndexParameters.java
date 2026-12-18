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
package org.apache.asterix.om.vector;

import java.io.Serial;
import java.io.Serializable;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.asterix.builders.IARecordBuilder;
import org.apache.asterix.common.exceptions.AsterixException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.vector.SparseVectorSearchAlgorithm;
import org.apache.asterix.common.vector.VectorSimilarityMetric;
import org.apache.asterix.formats.nontagged.SerializerDeserializerProvider;
import org.apache.asterix.om.base.ARecord;
import org.apache.asterix.om.base.AString;
import org.apache.asterix.om.base.IAObject;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;

public final class SparseVectorIndexParameters implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    public static final String SIMILARITY = "similarity";
    public static final String ALGORITHM = "algorithm";
    public static final List<String> NAMES = List.of(SIMILARITY, ALGORITHM);

    public static final Set<VectorSimilarityMetric> SUPPORTED_SIMILARITIES = EnumSet.of(VectorSimilarityMetric.DOT);
    public static final SparseVectorSearchAlgorithm DEFAULT_ALGORITHM = SparseVectorSearchAlgorithm.WAND;

    private final VectorSimilarityMetric similarity;
    private final SparseVectorSearchAlgorithm algorithm;

    public SparseVectorIndexParameters(VectorSimilarityMetric similarity, SparseVectorSearchAlgorithm algorithm) {
        this.similarity = Objects.requireNonNull(similarity);
        this.algorithm = Objects.requireNonNull(algorithm);
    }

    public VectorSimilarityMetric getSimilarity() {
        return similarity;
    }

    public SparseVectorSearchAlgorithm getAlgorithm() {
        return algorithm;
    }

    public static String supportedSimilarityList() {
        return SUPPORTED_SIMILARITIES.stream().map(m -> m.canonical().toUpperCase(Locale.ROOT))
                .collect(Collectors.joining(", "));
    }

    public void writeFields(IARecordBuilder recordBuilder) throws HyracksDataException {
        @SuppressWarnings("unchecked")
        ISerializerDeserializer<AString> stringSerde =
                SerializerDeserializerProvider.INSTANCE.getSerializerDeserializer(BuiltinType.ASTRING);
        ArrayBackedValueStorage fieldName = new ArrayBackedValueStorage();
        ArrayBackedValueStorage fieldValue = new ArrayBackedValueStorage();
        String[][] fields = { { SIMILARITY, similarity.canonical() }, { ALGORITHM, algorithm.label() } };
        for (String[] field : fields) {
            fieldName.reset();
            stringSerde.serialize(new AString(field[0]), fieldName.getDataOutput());
            fieldValue.reset();
            stringSerde.serialize(new AString(field[1]), fieldValue.getDataOutput());
            recordBuilder.addField(fieldName, fieldValue);
        }
    }

    public static SparseVectorIndexParameters readFields(ARecord indexRecord) throws AsterixException {
        String similarityValue = readString(indexRecord, SIMILARITY);
        String algorithmValue = readString(indexRecord, ALGORITHM);
        VectorSimilarityMetric similarity = VectorSimilarityMetric.fromAlias(similarityValue);
        SparseVectorSearchAlgorithm algorithm = SparseVectorSearchAlgorithm.fromLabel(algorithmValue);
        if (similarity == null || algorithm == null) {
            throw new AsterixException(ErrorCode.METADATA_ERROR,
                    "Missing or unrecognized sparse vector index parameters in index metadata: " + SIMILARITY + " = "
                            + similarityValue + ", " + ALGORITHM + " = " + algorithmValue);
        }
        return new SparseVectorIndexParameters(similarity, algorithm);
    }

    private static String readString(ARecord indexRecord, String name) {
        int position = indexRecord.getType().getFieldIndex(name);
        if (position < 0) {
            return null;
        }
        IAObject value = indexRecord.getValueByPos(position);
        return value.getType().getTypeTag() == ATypeTag.STRING ? ((AString) value).getStringValue() : null;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof SparseVectorIndexParameters other && similarity == other.similarity
                && algorithm == other.algorithm;
    }

    @Override
    public int hashCode() {
        return Objects.hash(similarity, algorithm);
    }

    @Override
    public String toString() {
        return "{" + SIMILARITY + ": " + similarity.canonical() + ", " + ALGORITHM + ": " + algorithm.label() + "}";
    }
}
