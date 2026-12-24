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
package org.apache.asterix.column.operation.lsm.flush;

import static org.apache.asterix.column.util.ColumnValuesUtil.getNormalizedTypeTag;
import static org.apache.asterix.column.util.SchemaConstants.META_RECORD_SCHEMA;
import static org.apache.asterix.column.util.SchemaConstants.RECORD_SCHEMA;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.asterix.column.metadata.AbstractColumnMetadata;
import org.apache.asterix.column.metadata.PathInfoSerializer;
import org.apache.asterix.column.metadata.PromotionBoundaries;
import org.apache.asterix.column.metadata.schema.AbstractSchemaNestedNode;
import org.apache.asterix.column.metadata.schema.AbstractSchemaNode;
import org.apache.asterix.column.metadata.schema.CollapseDetectorSettings;
import org.apache.asterix.column.metadata.schema.ColumnSchemaStats;
import org.apache.asterix.column.metadata.schema.ObjectSchemaNode;
import org.apache.asterix.column.metadata.schema.UnionSchemaNode;
import org.apache.asterix.column.metadata.schema.collection.AbstractCollectionSchemaNode;
import org.apache.asterix.column.metadata.schema.collection.ArraySchemaNode;
import org.apache.asterix.column.metadata.schema.collection.MapSchemaNode;
import org.apache.asterix.column.metadata.schema.collection.MultisetSchemaNode;
import org.apache.asterix.column.metadata.schema.primitive.PrimitiveSchemaNode;
import org.apache.asterix.column.metadata.schema.visitor.SchemaBuilderFromIATypeVisitor;
import org.apache.asterix.column.util.ColumnValuesUtil;
import org.apache.asterix.column.util.RunLengthIntArray;
import org.apache.asterix.column.util.SchemaJSONBuilderVisitor;
import org.apache.asterix.column.values.IColumnValuesWriter;
import org.apache.asterix.column.values.IColumnValuesWriterFactory;
import org.apache.asterix.column.values.writer.AbstractColumnValuesWriter;
import org.apache.asterix.common.config.StorageProperties.Option;
import org.apache.asterix.om.dictionary.AbstractFieldNamesDictionary;
import org.apache.asterix.om.dictionary.IFieldNamesDictionary;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.hyracks.data.std.primitive.IntegerPointable;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.storage.am.lsm.btree.column.api.IColumnWriteMultiPageOp;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMMemoryComponent;
import org.apache.hyracks.util.LogRedactionUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;

/**
 * Flush column metadata belongs to a flushing {@link ILSMMemoryComponent}
 * The schema here is mutable and can change according to the flushed records
 */
public class FlushColumnMetadata extends AbstractColumnMetadata {
    private static final Logger LOGGER = LogManager.getLogger();
    private static final CollapseDetectorSettings COLLAPSE_DISABLED = new CollapseDetectorSettings(
            o -> o == Option.STORAGE_COLUMN_COLLAPSE_ENABLED ? Boolean.FALSE : o.defaultValue());
    public final IntOpenHashSet orderedColumns;
    protected final Map<AbstractSchemaNestedNode, RunLengthIntArray> definitionLevels;
    private final Mutable<IColumnWriteMultiPageOp> multiPageOpRef;
    private final IFieldNamesDictionary fieldNamesDictionary;
    private final ObjectSchemaNode root;
    private final ObjectSchemaNode metaRoot;
    private final IColumnValuesWriterFactory columnWriterFactory;
    protected final List<IColumnValuesWriter> columnWriters;
    private final ArrayBackedValueStorage serializedMetadata;
    private final ArrayBackedValueStorage tempSerializedMetadata;
    private final ArrayBackedValueStorage serializedFieldNamesDictionary;
    private final PathInfoSerializer pathInfoSerializer;
    protected final IntArrayList nullWriterIndexes;
    private final boolean metaContainsKeys;
    private boolean changed;
    private boolean schemaEvolved;
    /**
     * Times a node of this schema has changed which names it routes to its map. The flush's page-sizing pre-pass
     * works on a copy of the schema and cannot follow such a change, so its writer copies the schema again on each.
     */
    private int routingChanges;
    /** The last number {@link #nextTupleNumber} gave. */
    private long tuplesNumbered;
    /** The collapse detector's thresholds for this index; see {@link CollapseDetectorSettings}. */
    private final CollapseDetectorSettings collapseDetectorSettings;
    /** Where this schema's collapses and promotions are counted; see {@link #setSchemaStats}. */
    private ColumnSchemaStats schemaStats = ColumnSchemaStats.detached();
    /** Number of components written so far. Schema nodes live across flushes and use it to detect a new flush. */
    private int flushNumber;
    protected int level;
    protected int repeated;
    protected int requiredTemporaryBuffersCount;

    public FlushColumnMetadata(ARecordType datasetType, ARecordType metaType, List<List<String>> primaryKeys,
            List<Integer> keySourceIndicator, IColumnValuesWriterFactory columnWriterFactory,
            Mutable<IColumnWriteMultiPageOp> multiPageOpRef, CollapseDetectorSettings collapseDetectorSettings)
            throws HyracksDataException {
        super(datasetType, metaType, primaryKeys.size());
        this.collapseDetectorSettings = collapseDetectorSettings;
        this.requiredTemporaryBuffersCount = 0;
        this.multiPageOpRef = multiPageOpRef;
        this.columnWriterFactory = columnWriterFactory;
        this.orderedColumns = new IntOpenHashSet();
        definitionLevels = new HashMap<>();
        columnWriters = new ArrayList<>();
        level = -1;
        repeated = 0;
        fieldNamesDictionary = AbstractFieldNamesDictionary.create();
        root = new ObjectSchemaNode();
        metaRoot = metaType != null ? new ObjectSchemaNode() : null;
        pathInfoSerializer = new PathInfoSerializer();
        nullWriterIndexes = new IntArrayList();
        //Add definition levels for the root
        addDefinitionLevelsAndGet(root);
        SchemaBuilderFromIATypeVisitor builder = new SchemaBuilderFromIATypeVisitor(this, primaryKeys);
        //Ensure all primary keys take the first column indexes
        metaContainsKeys = metaType != null && keySourceIndicator.get(0) == 1;
        if (metaContainsKeys) {
            addDefinitionLevelsAndGet(metaRoot);
            metaType.accept(builder, metaRoot);
            datasetType.accept(builder, root);
        } else {
            datasetType.accept(builder, root);
            if (metaRoot != null) {
                addDefinitionLevelsAndGet(metaRoot);
                metaType.accept(builder, metaRoot);
            }
        }

        serializedMetadata = new ArrayBackedValueStorage();
        tempSerializedMetadata = new ArrayBackedValueStorage();
        schemaEvolved = false;
        serializedFieldNamesDictionary = new ArrayBackedValueStorage();
        changed = true;
        serializeColumnsMetadata();
        swapSerializedColumnsMetadata();
    }

    public FlushColumnMetadata(ARecordType datasetType, ARecordType metaType, int numPrimaryKeys,
            boolean metaContainsKeys, IColumnValuesWriterFactory columnWriterFactory,
            Mutable<IColumnWriteMultiPageOp> multiPageOpRef, List<IColumnValuesWriter> columnWriters,
            int requiredTemporaryBuffers, IFieldNamesDictionary fieldNamesDictionary, ObjectSchemaNode root,
            ObjectSchemaNode metaRoot, Map<AbstractSchemaNestedNode, RunLengthIntArray> definitionLevels,
            ArrayBackedValueStorage serializedMetadata, CollapseDetectorSettings collapseDetectorSettings) {
        super(datasetType, metaType, numPrimaryKeys);
        this.collapseDetectorSettings = collapseDetectorSettings;
        this.requiredTemporaryBuffersCount = requiredTemporaryBuffers;
        this.multiPageOpRef = multiPageOpRef;
        this.columnWriterFactory = columnWriterFactory;
        this.orderedColumns = new IntOpenHashSet();
        this.definitionLevels = definitionLevels;
        this.columnWriters = columnWriters;
        level = -1;
        repeated = 0;
        this.fieldNamesDictionary = fieldNamesDictionary;
        this.root = root;
        this.metaRoot = metaRoot;
        this.metaContainsKeys = metaContainsKeys;
        pathInfoSerializer = new PathInfoSerializer();
        nullWriterIndexes = new IntArrayList();
        //Add definition levels for the root
        addDefinitionLevelsAndGet(root);
        this.serializedMetadata = serializedMetadata;
        this.tempSerializedMetadata = new ArrayBackedValueStorage();
        this.schemaEvolved = false;
        serializedFieldNamesDictionary = new ArrayBackedValueStorage();
        changed = false;
    }

    public FlushColumnMetadata(Mutable<IColumnWriteMultiPageOp> multiPageOpRef, ObjectSchemaNode root,
            Map<AbstractSchemaNestedNode, RunLengthIntArray> definitionLevels,
            IFieldNamesDictionary fieldNamesDictionary, IColumnValuesWriterFactory columnWriterFactory) {
        super(null, null, 0);
        this.multiPageOpRef = multiPageOpRef;
        // Only reads and merges schemas, never flushes: an armed detector would mark nodes collapsed that no map backs
        this.collapseDetectorSettings = COLLAPSE_DISABLED;
        this.columnWriterFactory = columnWriterFactory;
        this.orderedColumns = new IntOpenHashSet();
        this.definitionLevels = definitionLevels;
        this.columnWriters = new ArrayList<>();
        level = -1;
        repeated = 0;
        if (fieldNamesDictionary == null) {
            this.fieldNamesDictionary = AbstractFieldNamesDictionary.create();
        } else {
            this.fieldNamesDictionary = fieldNamesDictionary;
        }
        this.root = root;
        this.metaRoot = null;
        this.metaContainsKeys = false;
        pathInfoSerializer = new PathInfoSerializer();
        nullWriterIndexes = new IntArrayList();
        //Add definition levels for the root
        addDefinitionLevelsAndGet(root);
        serializedMetadata = new ArrayBackedValueStorage();
        tempSerializedMetadata = new ArrayBackedValueStorage();
        schemaEvolved = false;
        serializedFieldNamesDictionary = new ArrayBackedValueStorage();
        changed = true;
    }

    public IFieldNamesDictionary getFieldNamesDictionary() {
        return fieldNamesDictionary;
    }

    public ObjectSchemaNode getRoot() {
        return root;
    }

    public ObjectSchemaNode getMetaRoot() {
        return metaRoot;
    }

    public Mutable<IColumnWriteMultiPageOp> getMultiPageOpRef() {
        return multiPageOpRef;
    }

    @Override
    public IValueReference serializeColumnsAnnotations() throws HyracksDataException {
        return PromotionBoundaries.collect(flushNumber, root, metaRoot);
    }

    @Override
    public IValueReference serializeColumnsMetadata() throws HyracksDataException {
        if (changed) {
            try {
                serializeChanges();
                recordSchema(schemaStats, tempSerializedMetadata);
                logSchema(root, metaRoot, fieldNamesDictionary);
                schemaEvolved = true;
                changed = false;
            } catch (IOException e) {
                throw HyracksDataException.create(e);
            }
        } else if (!schemaEvolved) {
            return serializedMetadata;
        }
        return tempSerializedMetadata;
    }

    private void serializeChanges() throws IOException {
        tempSerializedMetadata.reset();
        DataOutput output = tempSerializedMetadata.getDataOutput();

        int writersOffsetPointer = reserveInt(output);
        int fieldNamesOffsetPointer = reserveInt(output);
        int schemaOffsetPointer = reserveInt(output);
        int metaSchemaOffsetPointer = reserveInt(output);
        int pathInfoOffsetPointer = reserveInt(output);

        //ColumnWriterInformation
        setOffset(writersOffsetPointer);
        output.writeInt(columnWriters.size());
        for (IColumnValuesWriter writer : columnWriters) {
            writer.serialize(output);
        }

        //FieldNames
        setOffset(fieldNamesOffsetPointer);
        fieldNamesDictionary.serialize(output);

        //Schema
        pathInfoSerializer.reset();
        setOffset(schemaOffsetPointer);
        root.serialize(output, pathInfoSerializer);
        if (metaRoot != null) {
            //Meta schema
            setOffset(metaSchemaOffsetPointer);
            metaRoot.serialize(output, pathInfoSerializer);
        }

        //Path info
        setOffset(pathInfoOffsetPointer);
        pathInfoSerializer.serialize(output, getNumberOfColumns());
    }

    @Override
    public void swapSerializedColumnsMetadata() {
        if (schemaEvolved) {
            ArrayBackedValueStorage.swap(serializedMetadata, tempSerializedMetadata);
            tempSerializedMetadata.reset();
            schemaEvolved = false;
        }
    }

    private int reserveInt(DataOutput output) throws IOException {
        int offset = tempSerializedMetadata.getLength();
        output.writeInt(-1);
        return offset;
    }

    private void setOffset(int pointer) {
        int offset = tempSerializedMetadata.getLength();
        IntegerPointable.setInteger(tempSerializedMetadata.getByteArray(), pointer, offset);
    }

    public static FlushColumnMetadata create(ARecordType datasetType, ARecordType metaType, int numPrimaryKeys,
            List<Integer> keySourceIndicator, IColumnValuesWriterFactory columnWriterFactory,
            Mutable<IColumnWriteMultiPageOp> multiPageOpRef, IValueReference serializedMetadata,
            CollapseDetectorSettings collapseDetectorSettings) throws HyracksDataException {
        boolean metaContainsKeys = metaType != null && keySourceIndicator.get(0) == 1;
        try {
            return createMutableMetadata(datasetType, metaType, numPrimaryKeys, metaContainsKeys, columnWriterFactory,
                    multiPageOpRef, serializedMetadata, collapseDetectorSettings);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    public static FlushColumnMetadata createMutableMetadata(ARecordType datasetType, ARecordType metaType,
            int numPrimaryKeys, boolean metaContainsKeys, IColumnValuesWriterFactory columnWriterFactory,
            Mutable<IColumnWriteMultiPageOp> multiPageOpRef, IValueReference serializedMetadata,
            CollapseDetectorSettings collapseDetectorSettings) throws IOException {
        DataInput input = new DataInputStream(new ByteArrayInputStream(serializedMetadata.getByteArray(),
                serializedMetadata.getStartOffset(), serializedMetadata.getLength()));
        //Skip offsets
        input.skipBytes(OFFSETS_SIZE);

        //ColumnWriter
        List<IColumnValuesWriter> writers = new ArrayList<>();
        int requiredTemporaryBuffers = deserializeWriters(input, writers, columnWriterFactory);

        //FieldNames
        IFieldNamesDictionary fieldNamesDictionary = AbstractFieldNamesDictionary.deserialize(input);

        //Schema
        Map<AbstractSchemaNestedNode, RunLengthIntArray> definitionLevels = new HashMap<>();
        ObjectSchemaNode root = (ObjectSchemaNode) AbstractSchemaNode.deserialize(input, definitionLevels);
        ObjectSchemaNode metaRoot = null;
        if (metaType != null) {
            metaRoot = (ObjectSchemaNode) AbstractSchemaNode.deserialize(input, definitionLevels);
        }

        ArrayBackedValueStorage schemaStorage = new ArrayBackedValueStorage(serializedMetadata.getLength());
        schemaStorage.append(serializedMetadata);
        logSchema(root, metaRoot, fieldNamesDictionary);
        return new FlushColumnMetadata(datasetType, metaType, numPrimaryKeys, metaContainsKeys, columnWriterFactory,
                multiPageOpRef, writers, requiredTemporaryBuffers, fieldNamesDictionary, root, metaRoot,
                definitionLevels, schemaStorage, collapseDetectorSettings);
    }

    @Override
    public void abort() throws HyracksDataException {
        DataInputStream input = new DataInputStream(new ByteArrayInputStream(serializedMetadata.getByteArray(),
                serializedMetadata.getStartOffset(), serializedMetadata.getLength()));
        try {
            abort(input);
            schemaEvolved = false;
            changed = false;
            recordSchema(schemaStats, serializedMetadata);
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    private void abort(DataInputStream input) throws IOException {
        input.skipBytes(OFFSETS_SIZE);
        level = -1;
        repeated = 0;
        changed = false;

        columnWriters.clear();
        deserializeWriters(input, columnWriters, columnWriterFactory);

        fieldNamesDictionary.abort(input);
        definitionLevels.clear();
        root.abort(input, definitionLevels);
        if (metaRoot != null) {
            metaRoot.abort(input, definitionLevels);
        }
    }

    public static int deserializeWriters(DataInput input, List<IColumnValuesWriter> writers,
            IColumnValuesWriterFactory columnWriterFactory) throws IOException {
        int numberOfRequiredTemporaryBuffers = 0;
        int numberOfWriters = input.readInt();
        for (int i = 0; i < numberOfWriters; i++) {
            IColumnValuesWriter writer = AbstractColumnValuesWriter.deserialize(input, columnWriterFactory);
            numberOfRequiredTemporaryBuffers += writer.getRequiredTemporaryBuffersCount();
            writers.add(writer);
        }

        return numberOfRequiredTemporaryBuffers;
    }

    /* ********************************************************
     * Column values related methods
     * ********************************************************
     */

    /**
     * Set {@link IColumnWriteMultiPageOp} for {@link IColumnValuesWriter}
     *
     * @param multiPageOp multi-buffer allocator
     */
    public void init(IColumnWriteMultiPageOp multiPageOp) throws HyracksDataException {
        flushNumber++;
        multiPageOpRef.setValue(multiPageOp);
        //Reset writer for the first write
        for (int i = 0; i < columnWriters.size(); i++) {
            columnWriters.get(i).reset();
        }
    }

    public IColumnValuesWriter getWriter(int columnIndex) {
        return columnWriters.get(columnIndex);
    }

    /* ********************************************************
     * Schema related methods
     * ********************************************************
     */

    /** Records that a node of this schema changed which names it routes to its map. */
    public void onRoutingChanged() {
        routingChanges++;
    }

    public int getRoutingChanges() {
        return routingChanges;
    }

    /** The current flush's number; see {@link #flushNumber}. */
    public int getFlushNumber() {
        return flushNumber;
    }

    public int getLevel() {
        return level;
    }

    @Override
    public int getNumberOfColumns() {
        return columnWriters.size();
    }

    public AbstractSchemaNode getOrCreateChild(AbstractSchemaNode child, ATypeTag childTypeTag,
            boolean replaceObjectDummyField) throws HyracksDataException {
        AbstractSchemaNode currentChild = child;
        ATypeTag normalizedTypeTag = getNormalizedTypeTag(childTypeTag);
        boolean newChild = currentChild == null;
        if (currentChild == null
                // special case(ASTERIXDB-3652): where initially the object has no child
                // hence an empty object was added, see ColumnTransformer.
                // but in later documents, object got a child with value NULL.
                // we need to record both NULL with the dummy MISSING in the union to maintain the structure.
                || (replaceObjectDummyField && normalizedTypeTag == ATypeTag.NULL)
                || normalizedTypeTag != ATypeTag.MISSING && normalizedTypeTag != ATypeTag.NULL
                        && currentChild.getTypeTag() != ATypeTag.UNION
                        && getNormalizedTypeTag(currentChild.getTypeTag()) != normalizedTypeTag) {
            //Create a new child or union type if required type is different from the current child type
            int visitedBatchVersion = newChild ? -1 : currentChild.getVisitedBatchVersion();
            currentChild = createChild(child, childTypeTag);
            //Missing will become UNION, hence only NULL and NULL will be replaced
            if (!newChild && (child.getTypeTag() == ATypeTag.NULL)) {
                //This will be a replaced child
                currentChild.setFormerChildNull(visitedBatchVersion);
            }
            //Flag that the schema has changed
            changed = true;
        }
        return currentChild;
    }

    public void enterLevel(AbstractSchemaNestedNode node) {
        level++;
        if (node.isCollection()) {
            repeated++;
        }
    }

    public void exitLevel(AbstractSchemaNestedNode node) {
        level--;
        if (node.isCollection()) {
            repeated--;
        }
    }

    public void enterNode(AbstractSchemaNestedNode parent, AbstractSchemaNode node) throws HyracksDataException {
        //Flush all definition levels from parent to child
        flushDefinitionLevels(level, parent, node);
        if (node.isObjectOrCollection()) {
            //Enter one more level for object, array, and multiset
            level++;
            if (node.isCollection()) {
                //Tells nested values that they are repeated
                repeated++;
            }
        }
    }

    public void exitNode(AbstractSchemaNode node) {
        if (node.isNested()) {
            //Add the nested node's level for all missing children (i.e., not entered for a record)
            definitionLevels.get((AbstractSchemaNestedNode) node).add(level);
            if (node.isObjectOrCollection()) {
                //Union nodes should not change the level as they are logical nodes
                level--;
            }
        }
        node.incrementCounter();
    }

    public void exitCollectionNode(AbstractCollectionSchemaNode collectionNode, int numberOfItems) {
        RunLengthIntArray collectionDefLevels = definitionLevels.get(collectionNode);
        //Add delimiter
        collectionDefLevels.add(level - 1);
        level--;
        repeated--;
        collectionNode.incrementCounter();
    }

    /**
     * Needed by {@link AbstractCollectionSchemaNode} to add the definition level for each item
     *
     * @param collectionSchemaNode collection node
     * @return collection node's definition level
     */
    public RunLengthIntArray getDefinitionLevels(AbstractCollectionSchemaNode collectionSchemaNode) {
        return definitionLevels.get(collectionSchemaNode);
    }

    public void clearDefinitionLevels(AbstractSchemaNestedNode nestedNode) {
        definitionLevels.get(nestedNode).reset();
    }

    public void flushDefinitionLevels(int level, AbstractSchemaNestedNode parent, AbstractSchemaNode node)
            throws HyracksDataException {
        flushDefinitionLevels(level, parent, node, false);
    }

    public void addNestedNull(AbstractSchemaNestedNode parent, AbstractSchemaNestedNode node,
            boolean includeChildColumns) throws HyracksDataException {
        //Flush all definition levels from parent to the current node
        flushDefinitionLevels(level, parent, node, includeChildColumns);
        //Add null value (+2) to say that both the parent and the child are present
        //A null is represented by the (childMask | (level which is not NULL))
        //{ "x": { "a": NULL } } --> In here, the nullLevel stored will be nullMask(2) | 1 (level of x)
        definitionLevels.get(node).add(ColumnValuesUtil.getNullMask(level + 2) | level);
        node.incrementCounter();
    }

    private void flushDefinitionLevels(int level, AbstractSchemaNestedNode parent, AbstractSchemaNode node,
            boolean includeChildColumns) throws HyracksDataException {
        if (parent != null) {
            RunLengthIntArray parentDefLevels = definitionLevels.get(parent);
            if (node.getCounter() < parentDefLevels.getSize()) {
                int parentMask = ColumnValuesUtil.getNullMask(level);
                int childMask = ColumnValuesUtil.getNullMask(level + 1);
                flushDefinitionLevels(parentMask, childMask, parentDefLevels, node, includeChildColumns);
            }
        }
    }

    public void close() {
        for (int i = 0; i < columnWriters.size(); i++) {
            columnWriters.get(i).close();
        }
        // In close, there is a rest call, where the buffer is being returned to @link ColumnBufferPool
        // hence, we should dereference the multiPageOp after close().
        //Dereference multiPageOp
        multiPageOpRef.setValue(null);
    }

    protected void flushDefinitionLevels(int parentMask, int childMask, RunLengthIntArray parentDefLevels,
            AbstractSchemaNode node, boolean includeChildColumns) throws HyracksDataException {
        int startIndex = node.getCounter();
        if (node.isNested()) {
            RunLengthIntArray childDefLevels = definitionLevels.get((AbstractSchemaNestedNode) node);
            flushNestedDefinitionLevel(parentMask, childMask, startIndex, parentDefLevels, childDefLevels);
        } else {
            IColumnValuesWriter writer = columnWriters.get(((PrimitiveSchemaNode) node).getColumnIndex());
            flushWriterDefinitionLevels(parentMask, childMask, startIndex, parentDefLevels, writer);
        }
        node.setCounter(parentDefLevels.getSize());
    }

    private void flushNestedDefinitionLevel(int parentMask, int childMask, int startIndex,
            RunLengthIntArray parentDefLevels, RunLengthIntArray childDefLevels) {
        if (parentDefLevels.getSize() == 0) {
            return;
        }
        //First, handle the first block as startIndex might be at the middle of a block
        //Get which block that startIndex resides
        int blockIndex = parentDefLevels.getBlockIndex(startIndex);
        //Get the remaining of the first block starting from startIndex
        int remainingValues = parentDefLevels.getBlockSize(blockIndex, startIndex);

        int firstBlockValue =
                ColumnValuesUtil.getChildValue(parentMask, childMask, parentDefLevels.getBlockValue(blockIndex));
        //Batch add all the remaining values
        childDefLevels.add(firstBlockValue, remainingValues);

        //Add other blocks as batches
        for (int i = blockIndex + 1; i < parentDefLevels.getNumberOfBlocks(); i++) {
            int blockValue = ColumnValuesUtil.getChildValue(parentMask, childMask, parentDefLevels.getBlockValue(i));
            childDefLevels.add(blockValue, parentDefLevels.getBlockSize(i));
        }
    }

    private void flushWriterDefinitionLevels(int parentMask, int childMask, int startIndex,
            RunLengthIntArray parentDefLevels, IColumnValuesWriter writer) throws HyracksDataException {
        if (parentDefLevels.getSize() == 0) {
            return;
        }
        /*
         * We might need only a fraction of the first block. Hence, we first determine how many definition level
         * values we need. Then, we write those definition levels.
         */
        int blockIndex = parentDefLevels.getBlockIndex(startIndex);
        int remainingValues = parentDefLevels.getBlockSize(blockIndex, startIndex);
        int firstBlockValue =
                ColumnValuesUtil.getChildValue(parentMask, childMask, parentDefLevels.getBlockValue(blockIndex));
        writer.writeLevels(firstBlockValue, remainingValues);

        //Write remaining definition levels from the remaining blocks
        for (int i = blockIndex + 1; i < parentDefLevels.getNumberOfBlocks(); i++) {
            int blockValue = ColumnValuesUtil.getChildValue(parentMask, childMask, parentDefLevels.getBlockValue(i));
            writer.writeLevels(blockValue, parentDefLevels.getBlockSize(i));
        }
    }

    protected AbstractSchemaNode createChild(AbstractSchemaNode child, ATypeTag childTypeTag)
            throws HyracksDataException {
        AbstractSchemaNode createdChild;
        ATypeTag normalizedTypeTag = getNormalizedTypeTag(childTypeTag);
        if (child != null) {
            if (child.getTypeTag() == ATypeTag.NULL) {
                //The previous child was a NULL. The new child needs to inherit the NULL definition levels
                int columnIndex = ((PrimitiveSchemaNode) child).getColumnIndex();
                RunLengthIntArray defLevels = columnWriters.get(columnIndex).getDefinitionLevelsIntArray();
                //Add the column index to be garbage collected
                nullWriterIndexes.add(columnIndex);
                createdChild = createChild(normalizedTypeTag);
                int mask = ColumnValuesUtil.getNullMask(level);
                flushDefinitionLevels(mask, mask, defLevels, createdChild, false);
            } else {
                //Different type. Make union
                createdChild = addDefinitionLevelsAndGet(new UnionSchemaNode(child, createChild(normalizedTypeTag)));
            }
        } else {
            createdChild = createChild(childTypeTag);
        }
        return createdChild;
    }

    protected AbstractSchemaNode createChild(ATypeTag childTypeTag) throws HyracksDataException {
        switch (childTypeTag) {
            case OBJECT:
                return addDefinitionLevelsAndGet(new ObjectSchemaNode());
            case ARRAY:
                return addDefinitionLevelsAndGet(new ArraySchemaNode());
            case MULTISET:
                return addDefinitionLevelsAndGet(new MultisetSchemaNode());
            case NULL:
            case MISSING:
            case BOOLEAN:
            case FLOAT:
            case DOUBLE:
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case STRING:
            case UUID:
            case DATE:
            case TIME:
            case DURATION:
            case DATETIME:
            case INTERVAL:
            case YEARMONTHDURATION:
            case DAYTIMEDURATION:
                int columnIndex = nullWriterIndexes.isEmpty() ? columnWriters.size() : nullWriterIndexes.removeInt(0);
                boolean primaryKey = columnIndex < getNumberOfPrimaryKeys();
                ATypeTag normalizedTypeTag = primaryKey ? childTypeTag : getNormalizedTypeTag(childTypeTag);
                boolean writeAlways = primaryKey || repeated > 0;
                boolean filtered = !primaryKey;
                int maxLevel = primaryKey ? 1 : level + 1;
                IColumnValuesWriter writer = columnWriterFactory.createValueWriter(normalizedTypeTag, columnIndex,
                        maxLevel, writeAlways, filtered);
                if (multiPageOpRef.getValue() != null) {
                    writer.reset();
                }
                requiredTemporaryBuffersCount += writer.getRequiredTemporaryBuffersCount();
                addColumn(columnIndex, writer);
                return new PrimitiveSchemaNode(columnIndex, normalizedTypeTag, primaryKey);
            default:
                throw new IllegalArgumentException("Unsupported type " + childTypeTag);

        }
    }

    /** Whether the schema nodes of this metadata run the collapse detector. */
    public boolean isCollapseDetectorEnabled() {
        return collapseDetectorSettings.enabled;
    }

    /**
     * Numbers the next tuple a transformer visits this schema's nodes for. The nodes count the names each tuple mints
     * in them, and outlive the flush (and its transformers) that made them, so the numbers never restart: numbered
     * per transformer, a flush's first tuple would continue the count of the previous flush's last.
     */
    public long nextTupleNumber() {
        return ++tuplesNumbered;
    }

    /**
     * The names one tuple may mint in an uncollapsed object before the node collapses and the rest route to its map;
     * unbounded when this flush never collapses. The flush enforces it, and its sizing pass counts with it.
     */
    public long getWideDocumentNames() {
        return collapseDetectorSettings.enabled ? collapseDetectorSettings.wideWindowNames() : Long.MAX_VALUE;
    }

    /**
     * Makes this schema count its collapses and promotions in {@code stats}, its index's counts, and records its
     * current shape there. Until then they are counted nowhere, as for a schema that is not an index's.
     */
    public void setSchemaStats(ColumnSchemaStats stats) {
        schemaStats = stats;
        recordSchema(stats, schemaEvolved ? tempSerializedMetadata : serializedMetadata);
    }

    private void recordSchema(ColumnSchemaStats stats, IValueReference serialized) {
        stats.onSchema(getNumberOfColumns(), serialized.getLength(), root, metaRoot);
    }

    public ColumnSchemaStats getSchemaStats() {
        return schemaStats;
    }

    public CollapseDetectorSettings getCollapseDetectorSettings() {
        return collapseDetectorSettings;
    }

    /**
     * Creates the collapsed representation for an object node whose field-name set is unbounded: a STRING key column
     * plus a shared value node.
     */
    public MapSchemaNode createMapNode() throws HyracksDataException {
        // The key column lives inside the map's repeated group, exactly like the value node, so it has to be created
        // in that level context. Creating it at the enclosing object's level would give it a lower max definition
        // level than the values it is paired with, and the two columns would no longer line up per entry.
        level++;
        repeated++;
        try {
            PrimitiveSchemaNode keyNode = (PrimitiveSchemaNode) createChild(ATypeTag.STRING);
            return (MapSchemaNode) addDefinitionLevelsAndGet(new MapSchemaNode(keyNode));
        } finally {
            level--;
            repeated--;
        }
    }

    protected void addColumn(int index, IColumnValuesWriter writer) {
        if (index == columnWriters.size()) {
            columnWriters.add(writer);
        } else {
            columnWriters.set(index, writer);
        }
    }

    protected AbstractSchemaNode addDefinitionLevelsAndGet(AbstractSchemaNestedNode nestedNode) {
        definitionLevels.put(nestedNode, new RunLengthIntArray());
        return nestedNode;
    }

    private static void logSchema(ObjectSchemaNode root, ObjectSchemaNode metaRoot,
            IFieldNamesDictionary fieldNamesDictionary) {
        if (!LOGGER.isDebugEnabled()) {
            return;
        }
        // Diagnostics only: this runs inside flushes and component opens, which must not fail because a schema
        // could not be rendered
        try {
            // This should be a low frequency object creation
            SchemaJSONBuilderVisitor schemaBuilder = new SchemaJSONBuilderVisitor(fieldNamesDictionary);
            String recordSchema = LogRedactionUtil.userData(schemaBuilder.build(root));
            LOGGER.debug("Schema for {} has changed: {}", RECORD_SCHEMA, recordSchema);
            if (metaRoot != null) {
                String metaRecordSchema = LogRedactionUtil.userData(schemaBuilder.build(metaRoot));
                LOGGER.debug("Schema for {} has changed: {}", META_RECORD_SCHEMA, metaRecordSchema);
            }
        } catch (Exception e) {
            LOGGER.warn("Unable to log the changed schema: {}", LogRedactionUtil.userData(String.valueOf(e)));
        }
    }

    public boolean isMetaContainsKey() {
        return metaContainsKeys;
    }

    public int getRequiredTemporaryBuffersCount() {
        return requiredTemporaryBuffersCount;
    }
}
