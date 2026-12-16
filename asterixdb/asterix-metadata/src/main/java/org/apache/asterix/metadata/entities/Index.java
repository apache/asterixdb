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

package org.apache.asterix.metadata.entities;

import java.io.Serial;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.apache.asterix.common.config.DatasetConfig.IndexType;
import org.apache.asterix.common.exceptions.AsterixException;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.common.transactions.IRecoveryManager.ResourceType;
import org.apache.asterix.metadata.MetadataCache;
import org.apache.asterix.metadata.api.IMetadataEntity;
import org.apache.asterix.metadata.utils.Creator;
import org.apache.asterix.metadata.utils.IndexUtil;
import org.apache.asterix.om.typecomputer.impl.TypeComputeUtils;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.AUnionType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.utils.NonTaggedFormatUtil;
import org.apache.asterix.om.utils.ProjectionFiltrationTypeUtil;
import org.apache.asterix.om.utils.RecordUtil;
import org.apache.asterix.om.vector.SparseVectorIndexParameters;
import org.apache.asterix.om.vector.VectorIndexParameters;
import org.apache.asterix.runtime.compression.CompressionManager;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.api.job.profiling.IndexStats;
import org.apache.hyracks.util.OptionalBoolean;

/**
 * Metadata describing an index.
 */
public class Index implements IMetadataEntity<Index>, Comparable<Index> {

    private static final long serialVersionUID = 4L;
    public static final int RECORD_INDICATOR = 0;
    public static final int META_RECORD_INDICATOR = 1;

    private final String databaseName;
    private final DataverseName dataverseName;
    // Enforced to be unique within a dataverse.
    private final String datasetName;
    // Enforced to be unique within a dataverse, dataset combination.
    private final String indexName;
    private final IndexType indexType;
    private final IIndexDetails indexDetails;
    private final boolean isPrimaryIndex;
    private final boolean isEnforced;
    // Type of pending operations with respect to atomic DDL operation
    private int pendingOp;
    private final Creator creator;
    private final String compressionScheme;

    public Index(String databaseName, DataverseName dataverseName, String datasetName, String indexName,
            IndexType indexType, IIndexDetails indexDetails, boolean isEnforced, boolean isPrimaryIndex, int pendingOp,
            Creator creator) {
        this(databaseName, dataverseName, datasetName, indexName, indexType, indexDetails, isEnforced, isPrimaryIndex,
                pendingOp, creator, CompressionManager.NONE);
    }

    /**
     * @param compressionScheme
     *            the block compression scheme of a secondary index. A primary index is compressed with its
     *            dataset's scheme and ignores this.
     */
    public Index(String databaseName, DataverseName dataverseName, String datasetName, String indexName,
            IndexType indexType, IIndexDetails indexDetails, boolean isEnforced, boolean isPrimaryIndex, int pendingOp,
            Creator creator, String compressionScheme) {
        boolean categoryOk = (indexType == null && indexDetails == null) || (IndexCategory
                .of(Objects.requireNonNull(indexType)) == ((AbstractIndexDetails) Objects.requireNonNull(indexDetails))
                        .getIndexCategory());
        if (!categoryOk) {
            throw new IllegalArgumentException();
        }
        this.databaseName = Objects.requireNonNull(databaseName);
        this.dataverseName = Objects.requireNonNull(dataverseName);
        this.datasetName = Objects.requireNonNull(datasetName);
        this.indexName = Objects.requireNonNull(indexName);
        this.indexType = indexType;
        this.indexDetails = indexDetails;
        this.isPrimaryIndex = isPrimaryIndex;
        this.isEnforced = isEnforced;
        this.pendingOp = pendingOp;
        this.creator = creator;
        this.compressionScheme = Objects.requireNonNull(compressionScheme);
    }

    @Deprecated
    public Index(String database, DataverseName dataverseName, String datasetName, String indexName,
            IndexType indexType, List<List<String>> keyFieldNames, List<Integer> keyFieldSourceIndicators,
            List<IAType> keyFieldTypes, boolean overrideKeyFieldTypes, boolean isEnforced, boolean isPrimaryIndex,
            int pendingOp, OptionalBoolean excludeUnknownKey, Creator creator) {
        this(database, dataverseName, datasetName,
                indexName, indexType, createSimpleIndexDetails(indexType, keyFieldNames, keyFieldSourceIndicators,
                        keyFieldTypes, overrideKeyFieldTypes, excludeUnknownKey),
                isEnforced, isPrimaryIndex, pendingOp, creator);
    }

    public static Index createPrimaryIndex(String database, DataverseName dataverseName, String datasetName,
            List<List<String>> keyFieldNames, List<Integer> keyFieldSourceIndicators, List<IAType> keyFieldTypes,
            int pendingOp, Creator creator) {
        return new Index(database, dataverseName, datasetName, datasetName, IndexType.BTREE,
                new ValueIndexDetails(keyFieldNames, keyFieldSourceIndicators, keyFieldTypes, false,
                        OptionalBoolean.empty(), OptionalBoolean.empty(), null, null, null),
                false, true, pendingOp, creator);
    }

    public String getDatabaseName() {
        return databaseName;
    }

    public DataverseName getDataverseName() {
        return dataverseName;
    }

    public String getDatasetName() {
        return datasetName;
    }

    public String getIndexName() {
        return indexName;
    }

    public IndexType getIndexType() {
        return indexType;
    }

    public boolean isPrimaryIndex() {
        return isPrimaryIndex;
    }

    public IIndexDetails getIndexDetails() {
        return indexDetails;
    }

    public boolean isEnforced() {
        return isEnforced;
    }

    public int getPendingOp() {
        return pendingOp;
    }

    public void setPendingOp(int pendingOp) {
        this.pendingOp = pendingOp;
    }

    public boolean isSampleIndex() {
        return indexType == IndexType.SAMPLE;
    }

    public boolean isSecondaryIndex() {
        return !isPrimaryIndex();
    }

    public Creator getCreator() {
        return creator;
    }

    public String getCompressionScheme() {
        return compressionScheme;
    }

    public boolean isPrimaryKeyIndex() {
        // a primary key index has no key field names
        return indexType == IndexType.BTREE && ((ValueIndexDetails) indexDetails).keyFieldNames.isEmpty();
    }

    public static MutablePair<IAType, Boolean> getNonNullableType(IAType keyType) {
        boolean nullable = false;
        IAType actualKeyType = keyType;
        // check open field whose type is ANY?
        if (NonTaggedFormatUtil.isOptional(keyType)) {
            actualKeyType = ((AUnionType) keyType).getActualType();
            nullable = true;
        }
        return new MutablePair<>(actualKeyType, nullable);
    }

    public static Pair<IAType, Boolean> getNonNullableOpenFieldType(Index index, IAType fieldType,
            List<String> fieldName, ARecordType recType) throws AlgebricksException {
        // check open field whose type is ANY?
        if (IndexUtil.castDefaultNull(index)) {
            MutablePair<IAType, Boolean> nonNullableType = getNonNullableType(fieldType);
            nonNullableType.setRight(true);
            return nonNullableType;
        }
        MutablePair<IAType, Boolean> keyPairType = null;
        IAType subType = recType;
        boolean nullable = false;
        for (int i = 0; i < fieldName.size(); i++) {
            if (subType instanceof AUnionType) {
                nullable = nullable || ((AUnionType) subType).isUnknownableType();
                subType = ((AUnionType) subType).getActualType();
            }
            if (subType instanceof ARecordType) {
                subType = ((ARecordType) subType).getFieldType(fieldName.get(i));
            } else {
                throw AsterixException.create(ErrorCode.COMPILATION_ILLEGAL_STATE, "Unexpected type " + fieldType);
            }

            if (subType == null) {
                keyPairType = Index.getNonNullableType(fieldType);
                break;
            }
        }
        if (subType != null) {
            keyPairType = Index.getNonNullableKeyFieldType(fieldName, recType);
        }
        keyPairType.setRight(keyPairType.getRight() || nullable);
        return keyPairType;
    }

    public static MutablePair<IAType, Boolean> getNonNullableKeyFieldType(List<String> expr, ARecordType recType)
            throws AlgebricksException {
        IAType keyType = Index.keyFieldType(expr, recType);
        // check open field whose type is ANY?
        MutablePair<IAType, Boolean> pair = getNonNullableType(keyType);
        pair.setRight(pair.getRight() || recType.isSubFieldNullable(expr));
        return pair;
    }

    private static IAType keyFieldType(List<String> expr, ARecordType recType) throws AlgebricksException {
        return recType.getSubFieldType(expr);
    }

    @Override
    public int hashCode() {
        return Objects.hash(indexName, datasetName, dataverseName, databaseName);
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Index)) {
            return false;
        }
        Index otherIndex = (Index) other;
        if (!indexName.equals(otherIndex.getIndexName())) {
            return false;
        }
        if (!datasetName.equals(otherIndex.getDatasetName())) {
            return false;
        }
        return Objects.equals(databaseName, otherIndex.databaseName)
                && dataverseName.equals(otherIndex.getDataverseName());
    }

    @Override
    public Index addToCache(MetadataCache cache) {
        return cache.addIndexIfNotExists(this);
    }

    @Override
    public Index dropFromCache(MetadataCache cache) {
        return cache.dropIndex(this);
    }

    @Override
    public int compareTo(Index otherIndex) {
        /* Gives a primary index first priority. */
        if (isPrimaryIndex && !otherIndex.isPrimaryIndex) {
            return -1;
        }
        if (!isPrimaryIndex && otherIndex.isPrimaryIndex) {
            return 1;
        }

        /* Gives a B-Tree index the second priority. */
        if (indexType == IndexType.BTREE && otherIndex.indexType != IndexType.BTREE) {
            return -1;
        }
        if (indexType != IndexType.BTREE && otherIndex.indexType == IndexType.BTREE) {
            return 1;
        }

        /* Gives a R-Tree index the third priority */
        if (indexType == IndexType.RTREE && otherIndex.indexType != IndexType.RTREE) {
            return -1;
        }
        if (indexType != IndexType.RTREE && otherIndex.indexType == IndexType.RTREE) {
            return 1;
        }

        /* Finally, compares based on names. */
        int result = indexName.compareTo(otherIndex.getIndexName());
        if (result != 0) {
            return result;
        }
        result = datasetName.compareTo(otherIndex.getDatasetName());
        if (result != 0) {
            return result;
        }
        result = dataverseName.compareTo(otherIndex.getDataverseName());
        if (result != 0) {
            return result;
        }
        return databaseName.compareTo(otherIndex.getDatabaseName());
    }

    public byte resourceType() throws CompilationException {
        switch (indexType) {
            case ARRAY:
            case BTREE:
            case SAMPLE:
                return ResourceType.LSM_BTREE;
            case VTREE:
                return ResourceType.LSM_VTREE;
            case RTREE:
                return ResourceType.LSM_RTREE;
            case LENGTH_PARTITIONED_NGRAM_INVIX:
            case LENGTH_PARTITIONED_WORD_INVIX:
            case SINGLE_PARTITION_NGRAM_INVIX:
            case SINGLE_PARTITION_WORD_INVIX:
            case SPARSE_VECTOR:
                return ResourceType.LSM_INVERTED_INDEX;
            default:
                throw new CompilationException(ErrorCode.COMPILATION_UNKNOWN_INDEX_TYPE, indexType);
        }
    }

    @Override
    public String toString() {
        //TODO(DB)
        return dataverseName + "." + datasetName + "." + indexName;
    }

    public enum IndexCategory {
        VALUE,
        TEXT,
        ARRAY,
        SAMPLE,
        VTREE,
        SPARSE_VECTOR;

        public static IndexCategory of(IndexType indexType) {
            switch (indexType) {
                case BTREE:
                case RTREE:
                    return VALUE;
                case SINGLE_PARTITION_WORD_INVIX:
                case SINGLE_PARTITION_NGRAM_INVIX:
                case LENGTH_PARTITIONED_WORD_INVIX:
                case LENGTH_PARTITIONED_NGRAM_INVIX:
                    return TEXT;
                case ARRAY:
                    return ARRAY;
                case SAMPLE:
                    return SAMPLE;
                case VTREE:
                    return VTREE;
                case SPARSE_VECTOR:
                    return SPARSE_VECTOR;
                default:
                    throw new IllegalArgumentException(String.valueOf(indexType));
            }
        }
    }

    public interface IIndexDetails extends Serializable {
        boolean isOverridingKeyFieldTypes();
    }

    public interface IKeyFieldsIndexDetails extends IIndexDetails {

        List<List<String>> getKeyFieldNames();

        List<Integer> getKeyFieldSourceIndicators();

        List<IAType> getKeyFieldTypes();
    }

    static abstract class AbstractIndexDetails implements IIndexDetails {

        private static final long serialVersionUID = 1L;

        abstract IndexCategory getIndexCategory();
    }

    public static final class ValueIndexDetails extends AbstractIndexDetails {

        private static final long serialVersionUID = 1L;

        private final List<List<String>> keyFieldNames;

        private final List<Integer> keyFieldSourceIndicators;

        private final List<IAType> keyFieldTypes;

        private final boolean overrideKeyFieldTypes;

        private final Boolean excludeUnknownKey;

        private final Boolean castDefaultNull;

        private final String castDatetimeFormat;

        private final String castDateFormat;

        private final String castTimeFormat;

        public ValueIndexDetails(List<List<String>> keyFieldNames, List<Integer> keyFieldSourceIndicators,
                List<IAType> keyFieldTypes, boolean overrideKeyFieldTypes, OptionalBoolean excludeUnknownKey,
                OptionalBoolean castDefaultNull, String castDatetimeFormat, String castDateFormat,
                String castTimeFormat) {
            this.keyFieldNames = keyFieldNames;
            this.keyFieldSourceIndicators = keyFieldSourceIndicators;
            this.keyFieldTypes = keyFieldTypes;
            this.overrideKeyFieldTypes = overrideKeyFieldTypes;
            this.excludeUnknownKey = excludeUnknownKey.isEmpty() ? null : excludeUnknownKey.get();
            this.castDefaultNull = castDefaultNull.isEmpty() ? null : castDefaultNull.get();
            this.castDatetimeFormat = castDatetimeFormat;
            this.castDateFormat = castDateFormat;
            this.castTimeFormat = castTimeFormat;
        }

        @Override
        IndexCategory getIndexCategory() {
            return IndexCategory.VALUE;
        }

        public List<List<String>> getKeyFieldNames() {
            return keyFieldNames;
        }

        public List<Integer> getKeyFieldSourceIndicators() {
            return keyFieldSourceIndicators;
        }

        public List<IAType> getKeyFieldTypes() {
            return keyFieldTypes;
        }

        public OptionalBoolean getExcludeUnknownKey() {
            return OptionalBoolean.ofNullable(excludeUnknownKey);
        }

        public OptionalBoolean getCastDefaultNull() {
            return OptionalBoolean.ofNullable(castDefaultNull);
        }

        public String getCastDatetimeFormat() {
            return castDatetimeFormat;
        }

        public String getCastDateFormat() {
            return castDateFormat;
        }

        public String getCastTimeFormat() {
            return castTimeFormat;
        }

        @Override
        public boolean isOverridingKeyFieldTypes() {
            return overrideKeyFieldTypes;
        }

        public ARecordType getIndexExpectedType() throws AlgebricksException {
            return ProjectionFiltrationTypeUtil.getRecordType(getKeyFieldNames());
        }
    }

    public static final class VectorIndexDetails extends AbstractIndexDetails {

        private static final long serialVersionUID = 2L;

        private final List<String> keyFieldNames;

        private final List<List<String>> includeFieldNames;

        private final List<Integer> includeFieldSourceIndicators;

        private final List<IAType> includeFieldTypes;

        private final boolean overrideKeyFieldTypes;

        private final VectorIndexParameters vectorParameters;

        public VectorIndexDetails(List<String> keyFieldNames, List<List<String>> includeFieldNames,
                List<Integer> includeFieldSourceIndicators, List<IAType> includeFieldTypes,
                boolean overrideKeyFieldTypes, VectorIndexParameters vectorParameters) {
            this.keyFieldNames = keyFieldNames;
            this.overrideKeyFieldTypes = overrideKeyFieldTypes;
            this.includeFieldNames = includeFieldNames;
            this.includeFieldTypes = includeFieldTypes;
            this.includeFieldSourceIndicators = includeFieldSourceIndicators;
            // A vector index is never without WITH parameters: `dimension` and `similarity` are mandatory at
            // DDL time and both are persisted, so every construction path — CREATE INDEX and metadata read
            // alike — has a validated object here. Enforcing it means consumers read parameters directly.
            this.vectorParameters = Objects.requireNonNull(vectorParameters, "vector index WITH parameters");
        }

        @Override
        IndexCategory getIndexCategory() {
            return IndexCategory.VTREE;
        }

        public List<List<String>> getIncludeFieldNames() {
            return includeFieldNames;
        }

        public List<Integer> getIncludeFieldSourceIndicators() {
            return includeFieldSourceIndicators;
        }

        public List<IAType> getIncludeFieldTypes() {
            return includeFieldTypes;
        }

        /** The index's validated {@code WITH} parameters; never {@code null}. */
        public VectorIndexParameters getVectorParameters() {
            return vectorParameters;
        }

        @Override
        public boolean isOverridingKeyFieldTypes() {
            return overrideKeyFieldTypes;
        }

        public List<List<String>> getKeyFieldNames() {
            return Collections.singletonList(keyFieldNames);
        }

        public ARecordType getIndexExpectedType() throws AlgebricksException {
            // For VECTOR indexes, we need to create a record type that includes both the key field and include fields
            List<List<String>> allFieldNames = new ArrayList<>();
            allFieldNames.add(keyFieldNames); // Add the vector field as the first field
            allFieldNames.addAll(includeFieldNames); // Add include fields
            return ProjectionFiltrationTypeUtil.getRecordType(allFieldNames);
        }
    }

    public static final class TextIndexDetails extends AbstractIndexDetails implements IKeyFieldsIndexDetails {

        private static final long serialVersionUID = 1L;

        private final List<List<String>> keyFieldNames;

        private final List<Integer> keyFieldSourceIndicators;

        private final List<IAType> keyFieldTypes;

        private final boolean overrideKeyFieldTypes;

        // ToDo: to allow index to access the full-text config in another dataverse,
        //   maybe we need to add a new field here fullTextConfigDataverseName for dataverse name of full-text config
        // Specific to FullText indexes.
        private final String fullTextConfigName;

        // Specific to NGRAM indexes.
        private final int gramLength;

        public TextIndexDetails(List<List<String>> keyFieldNames, List<Integer> keyFieldSourceIndicators,
                List<IAType> keyFieldTypes, boolean overrideKeyFieldTypes, int gramLength, String fullTextConfigName) {
            this.keyFieldNames = keyFieldNames;
            this.keyFieldTypes = keyFieldTypes;
            this.keyFieldSourceIndicators = keyFieldSourceIndicators;
            this.overrideKeyFieldTypes = overrideKeyFieldTypes;
            this.gramLength = gramLength;
            this.fullTextConfigName = fullTextConfigName;
        }

        @Override
        IndexCategory getIndexCategory() {
            return IndexCategory.TEXT;
        }

        public List<List<String>> getKeyFieldNames() {
            return keyFieldNames;
        }

        public List<Integer> getKeyFieldSourceIndicators() {
            return keyFieldSourceIndicators;
        }

        public List<IAType> getKeyFieldTypes() {
            return keyFieldTypes;
        }

        @Override
        public boolean isOverridingKeyFieldTypes() {
            return overrideKeyFieldTypes;
        }

        public int getGramLength() {
            return gramLength;
        }

        public String getFullTextConfigName() {
            return fullTextConfigName;
        }
    }

    public static final class SparseVectorIndexDetails extends AbstractIndexDetails implements IKeyFieldsIndexDetails {

        @Serial
        private static final long serialVersionUID = 1L;

        private final List<List<String>> keyFieldNames;
        private final List<Integer> keyFieldSourceIndicators;
        private final List<IAType> keyFieldTypes;
        private final boolean overrideKeyFieldTypes;
        private final SparseVectorIndexParameters parameters;

        public SparseVectorIndexDetails(List<List<String>> keyFieldNames, List<Integer> keyFieldSourceIndicators,
                List<IAType> keyFieldTypes, boolean overrideKeyFieldTypes, SparseVectorIndexParameters parameters) {
            this.keyFieldNames = keyFieldNames;
            this.keyFieldSourceIndicators = keyFieldSourceIndicators;
            this.keyFieldTypes = keyFieldTypes;
            this.overrideKeyFieldTypes = overrideKeyFieldTypes;
            this.parameters = Objects.requireNonNull(parameters);
        }

        public SparseVectorIndexParameters getParameters() {
            return parameters;
        }

        @Override
        IndexCategory getIndexCategory() {
            return IndexCategory.SPARSE_VECTOR;
        }

        public List<List<String>> getKeyFieldNames() {
            return keyFieldNames;
        }

        public List<Integer> getKeyFieldSourceIndicators() {
            return keyFieldSourceIndicators;
        }

        public List<IAType> getKeyFieldTypes() {
            return keyFieldTypes;
        }

        @Override
        public boolean isOverridingKeyFieldTypes() {
            return overrideKeyFieldTypes;
        }

        /** @return the type of the indexed field, or a fully open type if it is not declared */
        public ARecordType getVectorRecordType(ARecordType recordType, ARecordType metaType)
                throws AlgebricksException {
            ARecordType sourceType =
                    keyFieldSourceIndicators.getFirst() == META_RECORD_INDICATOR ? metaType : recordType;
            IAType fieldType = sourceType == null ? null : sourceType.getSubFieldType(keyFieldNames.getFirst());
            ARecordType vectorType = fieldType == null ? null : TypeComputeUtils.extractRecordType(fieldType);
            return vectorType != null ? vectorType : RecordUtil.FULLY_OPEN_RECORD_TYPE;
        }
    }

    public static class ArrayIndexDetails extends AbstractIndexDetails {

        private static final long serialVersionUID = 1L;

        private final List<ArrayIndexElement> elementList;

        private final boolean overrideKeyFieldTypes;

        public ArrayIndexDetails(List<ArrayIndexElement> elementList, boolean overrideKeyFieldTypes) {
            this.elementList = elementList;
            this.overrideKeyFieldTypes = overrideKeyFieldTypes;
        }

        @Override
        IndexCategory getIndexCategory() {
            return IndexCategory.ARRAY;
        }

        public List<ArrayIndexElement> getElementList() {
            return elementList;
        }

        @Override
        public boolean isOverridingKeyFieldTypes() {
            return overrideKeyFieldTypes;
        }

        public ARecordType getIndexExpectedType() throws AlgebricksException {
            List<ARecordType> types = new ArrayList<>();
            for (Index.ArrayIndexElement element : elementList) {
                types.add(
                        ProjectionFiltrationTypeUtil.getRecordType(element.getUnnestList(), element.getProjectList()));
            }
            return ProjectionFiltrationTypeUtil.merge(types);
        }
    }

    public static final class ArrayIndexElement implements Serializable {

        private static final long serialVersionUID = 1L;

        private final List<List<String>> unnestList;

        private final List<List<String>> projectList;

        private final List<IAType> typeList;

        private final int sourceIndicator;

        public ArrayIndexElement(List<List<String>> unnestList, List<List<String>> projectList, List<IAType> typeList,
                int sourceIndicator) {
            this.unnestList = unnestList != null ? unnestList : Collections.emptyList();
            this.projectList = projectList;
            this.typeList = typeList;
            this.sourceIndicator = sourceIndicator;
        }

        public List<List<String>> getUnnestList() {
            return unnestList;
        }

        public List<List<String>> getProjectList() {
            return projectList;
        }

        public List<IAType> getTypeList() {
            return typeList;
        }

        public int getSourceIndicator() {
            return sourceIndicator;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof ArrayIndexElement && Objects.equals(unnestList, ((ArrayIndexElement) obj).unnestList)
                    && Objects.equals(projectList, ((ArrayIndexElement) obj).projectList)
                    && Objects.equals(typeList, ((ArrayIndexElement) obj).typeList)
                    && sourceIndicator == ((ArrayIndexElement) obj).sourceIndicator;
        }
    }

    public static class SampleIndexDetails extends AbstractIndexDetails {

        private static final long serialVersionUID = 1L;

        private final List<List<String>> keyFieldNames;

        private final List<Integer> keyFieldSourceIndicators;

        private final List<IAType> keyFieldTypes;

        private final int sampleCardinalityTarget;

        private final long sourceCardinality;

        private final int sourceAvgItemSize;

        private final long sampleSeed;
        private final SampleMethod sampleMethod;
        private final Map<String, IndexStats> indexesStats;

        public enum SampleMethod {
            RANDOM("random"),
            FULL_SCAN("full-scan");

            private final String metadataName;

            SampleMethod(String metadataName) {
                this.metadataName = metadataName;
            }

            public String getMetadataName() {
                return metadataName;
            }

            public static SampleMethod fromMetadataName(String metadataName) {
                for (SampleMethod method : values()) {
                    if (method.metadataName.equals(metadataName)) {
                        return method;
                    }
                }
                throw new IllegalArgumentException(metadataName);
            }
        }

        public SampleIndexDetails(List<List<String>> keyFieldNames, List<Integer> keyFieldSourceIndicators,
                List<IAType> keyFieldTypes, int sampleCardinalityTarget, long sourceCardinality, int sourceAvgItemSize,
                long sampleSeed, SampleMethod sampleMethod, Map<String, IndexStats> indexesStats) {
            this.keyFieldNames = keyFieldNames;
            this.keyFieldSourceIndicators = keyFieldSourceIndicators;
            this.keyFieldTypes = keyFieldTypes;
            this.sampleCardinalityTarget = sampleCardinalityTarget;
            this.sourceCardinality = sourceCardinality;
            this.sourceAvgItemSize = sourceAvgItemSize;
            this.sampleSeed = sampleSeed;
            this.sampleMethod = sampleMethod;
            this.indexesStats = indexesStats;
        }

        @Override
        IndexCategory getIndexCategory() {
            return IndexCategory.SAMPLE;
        }

        public List<List<String>> getKeyFieldNames() {
            return keyFieldNames;
        }

        public List<Integer> getKeyFieldSourceIndicators() {
            return keyFieldSourceIndicators;
        }

        public List<IAType> getKeyFieldTypes() {
            return keyFieldTypes;
        }

        @Override
        public boolean isOverridingKeyFieldTypes() {
            return false;
        }

        public int getSampleCardinalityTarget() {
            return sampleCardinalityTarget;
        }

        public long getSourceCardinality() {
            return sourceCardinality;
        }

        public int getSourceAvgItemSize() {
            return sourceAvgItemSize;
        }

        public long getSampleSeed() {
            return sampleSeed;
        }

        public SampleMethod getSampleMethod() {
            return sampleMethod;
        }

        public boolean isFullScan() {
            return sampleMethod == SampleMethod.FULL_SCAN;
        }

        public Map<String, IndexStats> getIndexesStats() {
            return indexesStats;
        }
    }

    @Deprecated
    private static Index.IIndexDetails createSimpleIndexDetails(IndexType indexType, List<List<String>> keyFieldNames,
            List<Integer> keyFieldSourceIndicators, List<IAType> keyFieldTypes, boolean overrideKeyFieldTypes,
            OptionalBoolean excludeUnknownKey) {
        if (indexType == null) {
            return null;
        }
        switch (Index.IndexCategory.of(indexType)) {
            case VALUE:
                return new ValueIndexDetails(keyFieldNames, keyFieldSourceIndicators, keyFieldTypes,
                        overrideKeyFieldTypes, excludeUnknownKey, OptionalBoolean.empty(), null, null, null);
            case TEXT:
                if (excludeUnknownKey.isPresent()) {
                    throw new IllegalArgumentException("excludeUnknownKey");
                }
                return new TextIndexDetails(keyFieldNames, keyFieldSourceIndicators, keyFieldTypes,
                        overrideKeyFieldTypes, -1, null);
            default:
                throw new IllegalArgumentException(String.valueOf(indexType));
        }
    }
}
