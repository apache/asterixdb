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
package org.apache.asterix.column.filter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.asterix.column.assembler.value.IValueGetter;
import org.apache.asterix.column.assembler.value.IValueGetterFactory;
import org.apache.asterix.column.filter.iterable.accessor.ColumnFilterValueAccessorEvaluator;
import org.apache.asterix.column.filter.iterable.accessor.MissingEvaluator;
import org.apache.asterix.column.filter.iterable.accessor.UnionColumnFilterValueAccessorEvaluator;
import org.apache.asterix.column.filter.range.IColumnRangeFilterValueAccessor;
import org.apache.asterix.column.filter.range.accessor.ColumnRangeFilterValueAccessor;
import org.apache.asterix.column.filter.range.accessor.MissingColumnRangeFilterValueAccessor;
import org.apache.asterix.column.filter.range.accessor.NoOpColumnRangeFilterValueAccessor;
import org.apache.asterix.column.metadata.schema.AbstractSchemaNode;
import org.apache.asterix.column.metadata.schema.ObjectSchemaNode;
import org.apache.asterix.column.metadata.schema.UnionSchemaNode;
import org.apache.asterix.column.metadata.schema.collection.AbstractCollectionSchemaNode;
import org.apache.asterix.column.metadata.schema.primitive.MissingFieldSchemaNode;
import org.apache.asterix.column.metadata.schema.primitive.PrimitiveSchemaNode;
import org.apache.asterix.column.metadata.schema.visitor.PathExtractorVisitor;
import org.apache.asterix.column.metadata.schema.visitor.SchemaClipperVisitor;
import org.apache.asterix.column.values.IColumnValuesReader;
import org.apache.asterix.column.values.IColumnValuesReaderFactory;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.AbstractCollectionType;
import org.apache.asterix.om.types.IAType;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.storage.am.lsm.btree.column.impls.btree.ColumnBTreeReadLeafFrame;
import org.apache.hyracks.storage.am.lsm.btree.column.impls.btree.IColumnPageZeroReader;

public class FilterAccessorProvider {
    private final ObjectSchemaNode root;
    private final ObjectSchemaNode metaRoot;
    private final SchemaClipperVisitor clipperVisitor;
    private final IColumnValuesReaderFactory readerFactory;
    private final PathExtractorVisitor pathExtractorVisitor;
    private final Map<ARecordType, PrimitiveSchemaNode> cachedNodes;
    private final List<IColumnRangeFilterValueAccessor> filterAccessors;
    private final List<IColumnValuesReader> filterColumnReaders;
    private final IValueGetterFactory valueGetterFactory;
    /**
     * Set once the filter readers cannot supply the value at a filtered path, so no row of this component may be
     * filtered out on it: either the path crosses a collapsed node's map, whose entries no filter reader sees, or it
     * ends at an array or an object, of which a filter reader sees one item or field at a time and never the whole.
     * Filters only skip: the query still evaluates its predicate on whatever the scan returns.
     */
    private boolean pathUnfilterable;

    public FilterAccessorProvider(ObjectSchemaNode root, SchemaClipperVisitor clipperVisitor,
            IColumnValuesReaderFactory readerFactory, IValueGetterFactory valueGetterFactory) {
        this(root, null, clipperVisitor, readerFactory, valueGetterFactory);
    }

    public FilterAccessorProvider(ObjectSchemaNode root, ObjectSchemaNode metaRoot, SchemaClipperVisitor clipperVisitor,
            IColumnValuesReaderFactory readerFactory, IValueGetterFactory valueGetterFactory) {
        this.root = root;
        this.metaRoot = metaRoot;
        this.clipperVisitor = clipperVisitor;
        this.readerFactory = readerFactory;
        this.valueGetterFactory = valueGetterFactory;
        pathExtractorVisitor = new PathExtractorVisitor(readerFactory);
        cachedNodes = new HashMap<>();
        filterAccessors = new ArrayList<>();
        filterColumnReaders = new ArrayList<>();
    }

    public void reset() {
        cachedNodes.clear();
    }

    public IColumnRangeFilterValueAccessor createRangeFilterValueAccessor(ARecordType path, boolean min)
            throws HyracksDataException {
        PrimitiveSchemaNode node = cachedNodes.get(path);
        if (node == null) {
            AbstractSchemaNode pathNode = getNode(path);
            if (pathNode == null) {
                return NoOpColumnRangeFilterValueAccessor.INSTANCE;
            }
            node = (PrimitiveSchemaNode) (pathNode.isNested() ? MissingFieldSchemaNode.INSTANCE : pathNode);
            cachedNodes.put(path, node);
        }

        if (node.isPrimaryKey()) {
            return NoOpColumnRangeFilterValueAccessor.INSTANCE;
        }

        ATypeTag typeTag = node.getTypeTag();
        if (typeTag == ATypeTag.MISSING) {
            return MissingColumnRangeFilterValueAccessor.INSTANCE;
        }
        IColumnRangeFilterValueAccessor accessor =
                new ColumnRangeFilterValueAccessor(node.getColumnIndex(), typeTag, min);
        filterAccessors.add(accessor);
        return accessor;
    }

    /**
     * @param path               the path to read
     * @param safeOnNestedValues whether the filter may run even where the path holds arrays or objects, which are not
     *                           read whole: true if none can satisfy it, as when the value is only compared with a
     *                           non-nested constant, so whatever is read in their place is harmless
     */
    public IScalarEvaluator createColumnAccessEvaluator(ARecordType path, boolean safeOnNestedValues)
            throws HyracksDataException {
        List<IColumnValuesReader> readers = createReaders(path, safeOnNestedValues);
        if (readers.isEmpty()) {
            pathUnfilterable = true;
            return MissingEvaluator.INSTANCE;
        } else if (readers.size() == 1) {
            IColumnValuesReader reader = readers.get(0);
            IValueGetter valueGetter = valueGetterFactory.createValueGetter(reader.getTypeTag());
            return new ColumnFilterValueAccessorEvaluator(reader, valueGetter);
        }
        // Union readers
        IColumnValuesReader[] unionReaders = new IColumnValuesReader[readers.size()];
        IValueGetter[] valueGetters = new IValueGetter[readers.size()];
        for (int i = 0; i < readers.size(); i++) {
            IColumnValuesReader reader = readers.get(i);
            unionReaders[i] = reader;
            valueGetters[i] = valueGetterFactory.createValueGetter(reader.getTypeTag());
        }
        return new UnionColumnFilterValueAccessorEvaluator(unionReaders, valueGetters);
    }

    /**
     * Whether the value at a filtered path could not be read since {@link #clearPathUnfilterable()}, so this
     * component's rows must not be filtered on the expressions built since.
     */
    public boolean isPathUnfilterable() {
        return pathUnfilterable;
    }

    /** Forgets the unfilterable paths met so far: call before building each conjunct of a filter. */
    public void clearPathUnfilterable() {
        pathUnfilterable = false;
    }

    public void initializeFilterReaders() {
        // This primary key level reader will help us avoid skipping filter values when an anti-matter is encountered
        IColumnValuesReader primaryKeyLevelReader = readerFactory.createValueReader(ATypeTag.MISSING, 0, 1, true);
        filterColumnReaders.add(0, primaryKeyLevelReader);
    }

    public List<IColumnRangeFilterValueAccessor> getFilterAccessors() {
        return filterAccessors;
    }

    public List<IColumnValuesReader> getFilterColumnReaders() {
        return filterColumnReaders;
    }

    public static void setFilterValues(List<IColumnRangeFilterValueAccessor> filterValueAccessors,
            ColumnBTreeReadLeafFrame frame) throws HyracksDataException {
        IColumnPageZeroReader pageZeroReader = frame.getColumnPageZeroReader();
        for (int i = 0; i < filterValueAccessors.size(); i++) {
            ColumnRangeFilterValueAccessor accessor = (ColumnRangeFilterValueAccessor) filterValueAccessors.get(i);
            int columnIndex = accessor.getColumnIndex();
            long normalizedValue;
            if (pageZeroReader.isValidColumn(columnIndex)) {
                normalizedValue = accessor.isMin() ? pageZeroReader.getColumnFilterMin(columnIndex)
                        : pageZeroReader.getColumnFilterMax(columnIndex);
            } else {
                // Column is missing
                normalizedValue = accessor.isMin() ? Long.MAX_VALUE : Long.MIN_VALUE;
            }
            accessor.setNormalizedValue(normalizedValue);
        }
    }

    /** @return the path's leaf, or null when the path crosses a collapsed node's map and must not be filtered on */
    private AbstractSchemaNode getNode(ARecordType path) throws HyracksDataException {
        ObjectSchemaNode dataPath = (ObjectSchemaNode) path.accept(clipperVisitor, root);
        if (crossesCollapsedMap(dataPath)) {
            return null;
        }
        AbstractSchemaNode node = dataPath.accept(pathExtractorVisitor, null);
        if (node.getTypeTag() == ATypeTag.MISSING && metaRoot != null) {
            //Try meta
            ObjectSchemaNode metaPath = (ObjectSchemaNode) path.accept(clipperVisitor, metaRoot);
            if (crossesCollapsedMap(metaPath)) {
                return null;
            }
            node = metaPath.accept(pathExtractorVisitor, null);
        }

        return node;
    }

    /**
     * Whether a clipped path holds a collapsed node's map. The clipper adds the map wherever the requested name may
     * live in it, and the path extractor follows only an object's first child, so a filter built from the path would
     * read the column alone -- or the map's shared values -- and drop rows whose value sits in a map entry.
     */
    private static boolean crossesCollapsedMap(AbstractSchemaNode node) {
        if (node instanceof ObjectSchemaNode object) {
            if (object.isMapified()) {
                return true;
            }
            for (AbstractSchemaNode child : object.getChildren()) {
                if (crossesCollapsedMap(child)) {
                    return true;
                }
            }
        } else if (node instanceof AbstractCollectionSchemaNode collection) {
            return collection.getItemNode() != null && crossesCollapsedMap(collection.getItemNode());
        } else if (node instanceof UnionSchemaNode union) {
            for (AbstractSchemaNode child : union.getChildren().values()) {
                if (crossesCollapsedMap(child)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether the value at the path may be an array or an object. The path extractor would go on to the first column
     * below it, and in a union it would skip the nested types, taking a row holding one for a row holding nothing.
     */
    private static boolean endsAtNestedValue(IAType path, AbstractSchemaNode node) {
        if (path instanceof ARecordType recordType && node instanceof ObjectSchemaNode object) {
            // a path has a single field at each level
            IAType fieldType = recordType.getFieldTypes()[0];
            for (AbstractSchemaNode child : object.getChildren()) {
                if (endsAtNestedValue(fieldType, child)) {
                    return true;
                }
            }
            return false;
        } else if (path instanceof AbstractCollectionType collectionType
                && node instanceof AbstractCollectionSchemaNode collection) {
            return collection.getItemNode() != null
                    && endsAtNestedValue(collectionType.getItemType(), collection.getItemNode());
        } else if (node instanceof UnionSchemaNode union) {
            return union.getChildren().values().stream().anyMatch(AbstractSchemaNode::isNested);
        }
        return node.isNested();
    }

    private boolean isUnfilterable(ARecordType path, ObjectSchemaNode clippedPath, boolean safeOnNestedValues) {
        return crossesCollapsedMap(clippedPath) || !safeOnNestedValues && endsAtNestedValue(path, clippedPath);
    }

    /**
     * @return the path's readers, or none when the path must not be filtered on, which includes a path holding only
     *         arrays and objects: those have no column of their own to read
     */
    private List<IColumnValuesReader> createReaders(ARecordType path, boolean safeOnNestedValues)
            throws HyracksDataException {
        List<IColumnValuesReader> readers = Collections.emptyList();
        if (!cachedNodes.containsKey(path)) {
            ObjectSchemaNode dataPath = (ObjectSchemaNode) path.accept(clipperVisitor, root);
            if (isUnfilterable(path, dataPath, safeOnNestedValues)) {
                return Collections.emptyList();
            }
            readers = pathExtractorVisitor.getOrCreateReaders(dataPath, filterColumnReaders);
            if (readers.isEmpty() && metaRoot != null) {
                //Try meta
                ObjectSchemaNode metaPath = (ObjectSchemaNode) path.accept(clipperVisitor, metaRoot);
                if (isUnfilterable(path, metaPath, safeOnNestedValues)) {
                    return Collections.emptyList();
                }
                readers = pathExtractorVisitor.getOrCreateReaders(metaPath, filterColumnReaders);
            }

            if (readers.isEmpty()) {
                cachedNodes.put(path, (PrimitiveSchemaNode) MissingFieldSchemaNode.INSTANCE);
            }
        }

        return readers;
    }
}
