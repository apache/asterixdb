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
package org.apache.asterix.lang.common.util;

import static org.apache.asterix.om.vector.SparseVectorIndexParameters.ALGORITHM;
import static org.apache.asterix.om.vector.SparseVectorIndexParameters.SIMILARITY;

import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.vector.SparseVectorSearchAlgorithm;
import org.apache.asterix.common.vector.VectorSimilarityMetric;
import org.apache.asterix.lang.common.expression.RecordConstructor;
import org.apache.asterix.object.base.AdmObjectNode;
import org.apache.asterix.object.base.AdmStringNode;
import org.apache.asterix.object.base.IAdmNode;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.vector.SparseVectorIndexParameters;
import org.apache.hyracks.api.exceptions.SourceLocation;

public class SparseVectorIndexDeclUtil {

    private SparseVectorIndexDeclUtil() {
    }

    public static SparseVectorIndexParameters validateAndGetParameters(RecordConstructor withRecord,
            SourceLocation sourceLoc) throws CompilationException {
        if (withRecord == null) {
            throw error(sourceLoc, "A sparse vector index requires a WITH clause specifying `" + SIMILARITY + "`.");
        }
        AdmObjectNode node = ExpressionUtils.toNode(withRecord);
        for (String name : node.getFieldNames()) {
            if (!SparseVectorIndexParameters.NAMES.contains(name)) {
                throw error(sourceLoc, "Unknown field `" + name + "` in WITH clause. Allowed fields: "
                        + String.join(", ", SparseVectorIndexParameters.NAMES));
            }
        }
        return new SparseVectorIndexParameters(validateSimilarity(node, sourceLoc), validateAlgorithm(node, sourceLoc));
    }

    private static VectorSimilarityMetric validateSimilarity(AdmObjectNode node, SourceLocation sourceLoc)
            throws CompilationException {
        IAdmNode value = node.get(SIMILARITY);
        if (value == null) {
            throw error(sourceLoc, "Missing required parameter `" + SIMILARITY + "` in WITH clause.");
        }
        VectorSimilarityMetric metric = value.getType() == ATypeTag.STRING
                ? VectorSimilarityMetric.fromAlias(((AdmStringNode) value).get()) : null;
        if (metric == null || !SparseVectorIndexParameters.SUPPORTED_SIMILARITIES.contains(metric)) {
            throw error(sourceLoc, "Invalid `" + SIMILARITY + "` parameter value for a sparse vector index. "
                    + "Allowed values: " + SparseVectorIndexParameters.supportedSimilarityList());
        }
        return metric;
    }

    private static SparseVectorSearchAlgorithm validateAlgorithm(AdmObjectNode node, SourceLocation sourceLoc)
            throws CompilationException {
        IAdmNode value = node.get(ALGORITHM);
        if (value == null) {
            return SparseVectorIndexParameters.DEFAULT_ALGORITHM;
        }
        SparseVectorSearchAlgorithm algorithm = value.getType() == ATypeTag.STRING
                ? SparseVectorSearchAlgorithm.fromLabel(((AdmStringNode) value).get()) : null;
        if (algorithm == null) {
            throw error(sourceLoc, "Invalid `" + ALGORITHM + "` parameter value. Allowed values: "
                    + SparseVectorSearchAlgorithm.labelList());
        }
        return algorithm;
    }

    private static CompilationException error(SourceLocation sourceLoc, String message) {
        return new CompilationException(ErrorCode.COMPILATION_VECTOR_INDEX_CREATION_FAILED, sourceLoc, message);
    }
}
