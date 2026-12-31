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
package org.apache.asterix.column.metadata.schema.visitor;

import static org.apache.asterix.om.dictionary.AbstractFieldNamesDictionary.MAP_FIELD_NAME_INDEX;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.asterix.column.metadata.PromotionBoundaries;
import org.apache.asterix.column.metadata.schema.AbstractSchemaNode;
import org.apache.asterix.column.metadata.schema.ObjectSchemaNode;
import org.apache.asterix.column.metadata.schema.UnionSchemaNode;
import org.apache.asterix.column.metadata.schema.collection.AbstractCollectionSchemaNode;
import org.apache.asterix.column.metadata.schema.primitive.MissingFieldSchemaNode;
import org.apache.asterix.column.metadata.schema.primitive.PrimitiveSchemaNode;
import org.apache.asterix.dataflow.data.nontagged.serde.AStringSerializerDeserializer;
import org.apache.asterix.om.base.AMutableString;
import org.apache.asterix.om.dictionary.IFieldNamesDictionary;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.AUnionType;
import org.apache.asterix.om.types.AbstractCollectionType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.types.IATypeVisitor;
import org.apache.asterix.om.types.hierachy.ATypeHierarchy;
import org.apache.asterix.runtime.projection.FunctionCallInformation;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.util.string.UTF8StringReader;
import org.apache.hyracks.util.string.UTF8StringWriter;

import it.unimi.dsi.fastutil.ints.Int2ObjectMap;

public class SchemaClipperVisitor implements IATypeVisitor<AbstractSchemaNode, AbstractSchemaNode> {
    private final IFieldNamesDictionary fieldNamesDictionary;
    private final IWarningCollector warningCollector;
    private final Map<String, FunctionCallInformation> functionCallInfoMap;
    private PromotionBoundaries.Source promotionBoundariesSource;
    private Int2ObjectMap<PromotionBoundaries.Boundary> promotionBoundaries;
    private boolean ignoreFlatType;
    private boolean readNullAncestors;
    private int depth;
    private final AMutableString mutableString = new AMutableString("");
    private final AStringSerializerDeserializer stringSerDer =
            new AStringSerializerDeserializer(new UTF8StringWriter(), new UTF8StringReader());

    public SchemaClipperVisitor(IFieldNamesDictionary fieldNamesDictionary,
            Map<String, FunctionCallInformation> functionCallInfoMap, IWarningCollector warningCollector) {
        this.fieldNamesDictionary = fieldNamesDictionary;
        this.functionCallInfoMap = functionCallInfoMap;
        this.warningCollector = warningCollector;
        ignoreFlatType = false;
    }

    /**
     * Promotion boundaries of the components being read, so a promoted field fully in its column skips the map. Null
     * if unknown. Fetched on the first promoted field.
     */
    public void setPromotionBoundaries(PromotionBoundaries.Source promotionBoundariesSource) {
        this.promotionBoundariesSource = promotionBoundariesSource;
        promotionBoundaries = null;
    }

    private Int2ObjectMap<PromotionBoundaries.Boundary> promotionBoundaries() throws HyracksDataException {
        if (promotionBoundariesSource != null) {
            promotionBoundaries = promotionBoundariesSource.get();
            promotionBoundariesSource = null;
        }
        return promotionBoundaries;
    }

    /**
     * Clips the schema for a projection. Unlike a filter, it keeps the first column of each object on a requested path,
     * even if the requested field isn't there: that column is the only sure way to see the object was null, and
     * {@code a.b.c} of a null {@code b} must read null, not missing.
     */
    public ObjectSchemaNode clipProjection(ARecordType requestedType, ObjectSchemaNode root) {
        readNullAncestors = true;
        try {
            return (ObjectSchemaNode) requestedType.accept(this, root);
        } finally {
            readNullAncestors = false;
        }
    }

    public void setIgnoreFlatType(boolean ignoreFlatType) {
        this.ignoreFlatType = ignoreFlatType;
    }

    @Override
    public AbstractSchemaNode visit(ARecordType recordType, AbstractSchemaNode arg) {
        if (isNotCompatible(recordType, arg)) {
            // A value of another type (e.g. null) may be here; null must answer the requested field with null
            return readNullAncestors && arg.getTypeTag() != ATypeTag.MISSING ? anyColumn(arg)
                    : MissingFieldSchemaNode.INSTANCE;
        }
        depth++;
        try {
            AbstractSchemaNode clipped = clipObject(recordType, arg);
            if (readNullAncestors && arg instanceof UnionSchemaNode union) {
                return withOtherTypes(union, union.getChild(ATypeTag.OBJECT), clipped);
            }
            return clipped;
        } finally {
            depth--;
        }
    }

    private AbstractSchemaNode clipObject(ARecordType recordType, AbstractSchemaNode arg) {
        String[] fieldNames = recordType.getFieldNames();
        IAType[] fieldTypes = recordType.getFieldTypes();
        ObjectSchemaNode objectNode = getActualNode(arg, ATypeTag.OBJECT, ObjectSchemaNode.class);

        ObjectSchemaNode clippedObjectNode = new ObjectSchemaNode();
        List<IValueReference> collapsedLookups = null;
        int firstColumnChild = readNullAncestors && depth > 1 ? firstColumnChild(objectNode) : MAP_FIELD_NAME_INDEX;
        try {
            for (int i = 0; i < fieldNames.length; i++) {
                int fieldNameIndex = fieldNamesDictionary.getFieldNameIndex(fieldNames[i]);
                if (fieldNameIndex == -1) {
                    // Either genuinely absent, or collapsed into the map — map keys are stored as values in the key
                    // column and are deliberately never interned, so they can never resolve here.
                    if (objectNode.isMapified()) {
                        if (collapsedLookups == null) {
                            collapsedLookups = new ArrayList<>();
                        }
                        collapsedLookups.add(serializeName(fieldNames[i]));
                    }
                    continue;
                }
                if (objectNode.isMapified() && objectNode.getChild(fieldNameIndex) == MissingFieldSchemaNode.INSTANCE) {
                    /*
                     * Resolves, but only because some other node interned the name: the dictionary is shared by the
                     * whole schema, and this node routes every name it has no child for into its map. So the field
                     * can only live in the map. A missing child must not be added next to the map either -- the
                     * assembler has no column to read for it.
                     */
                    if (collapsedLookups == null) {
                        collapsedLookups = new ArrayList<>();
                    }
                    collapsedLookups.add(serializeName(fieldNames[i]));
                    continue;
                }
                if (objectNode.isPromoted(fieldNameIndex)
                        && !objectNode.holdsEveryValueOfItsKey(fieldNameIndex, promotionBoundaries())) {
                    // Older components may still hold this field in the map: read both.
                    if (collapsedLookups == null) {
                        collapsedLookups = new ArrayList<>();
                    }
                    collapsedLookups.add(serializeName(fieldNames[i]));
                }
                AbstractSchemaNode child = objectNode.getChild(fieldNameIndex);
                AbstractSchemaNode clippedChild = fieldTypes[i].accept(this, child);
                if (fieldNameIndex == firstColumnChild && clippedChild == MissingFieldSchemaNode.INSTANCE) {
                    // Asked for as a type it never had, the first child must still be read: it shows the object null
                    clippedChild = anyColumn(child);
                }
                clippedObjectNode.addChild(fieldNameIndex, clippedChild);
            }
            if (collapsedLookups != null) {
                /*
                 * A requested name with no column, or a promoted one, may be in the collapsed map, so the map has to be
                 * read to answer the query — returning without it would silently answer "missing" for a field that is
                 * present. The requested names travel with the clipped node so the assembler can drop entries the
                 * query never asked for, rather than rebuilding the entire object and leaving the caller to select.
                 */
                clippedObjectNode.addChild(MAP_FIELD_NAME_INDEX, objectNode.getMapNode().clip(collapsedLookups));
            }
            if (readNullAncestors && depth > 1) {
                if (!readsAColumn(clippedObjectNode)) {
                    // No requested field here, but the object itself may be null; the query sees nothing else of it
                    return witnessColumn(objectNode);
                }
                keepFirstColumn(objectNode, firstColumnChild, clippedObjectNode);
            }
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }

        return clippedObjectNode;
    }

    private static boolean readsAColumn(ObjectSchemaNode clippedObjectNode) {
        for (AbstractSchemaNode child : clippedObjectNode.getChildren()) {
            if (child != MissingFieldSchemaNode.INSTANCE) {
                return true;
            }
        }
        return false;
    }

    /**
     * Adds the object's first column to a clipping that reads others of its columns. A read clips the newest
     * component's schema, but a page written before a column existed, in an older component, in the older part of a
     * merged one or earlier in the same flush, holds no value for it and reads it as missing at the root: a requested
     * column alone can turn a null object into a missing one. The first column is the object's oldest, so a page that
     * holds the object null holds it with the null, and null wins when an object's columns disagree (see
     * ObjectValueAssembler). That holds as long as children are only appended, an empty object's placeholder column is
     * taken over by its first field (ObjectSchemaNode), and a null-only field's column by the first column under the
     * object it becomes (FlushColumnMetadata). In an object born collapsed, the first column after the map is its first
     * promoted key: a component it may be absent from has the map read instead, as no requested promoted key is fully
     * held there, and the map holds the nulls just as well.
     */
    private static void keepFirstColumn(ObjectSchemaNode objectNode, int firstColumnChild,
            ObjectSchemaNode clippedObjectNode) {
        if (firstColumnChild == MAP_FIELD_NAME_INDEX
                || clippedObjectNode.getChild(firstColumnChild) != MissingFieldSchemaNode.INSTANCE) {
            // An object with only a map has it read already; a requested first child keeps its own first column
            return;
        }
        clippedObjectNode.addNullWitness(firstColumnChild, witnessColumn(objectNode.getChild(firstColumnChild)));
    }

    /** The field name index of the object's first child other than its map, or the map's if it has no other. */
    private static int firstColumnChild(ObjectSchemaNode object) {
        for (int fieldNameIndex : object.getChildrenFieldNameIndexes()) {
            if (fieldNameIndex != MAP_FIELD_NAME_INDEX) {
                return fieldNameIndex;
            }
        }
        return MAP_FIELD_NAME_INDEX;
    }

    /**
     * One column of {@code node}: enough to tell whether it or a parent is null or missing, and what type its value
     * has, which a type check the query pushed down to the read may look at. So a union is read whole, except inside an
     * object, whose fields the check does not see.
     */
    private static AbstractSchemaNode anyColumn(AbstractSchemaNode node) {
        return oneColumn(node, true);
    }

    /**
     * One column of {@code node} that only has to show it or a parent null, its value going unseen by the query. A
     * union is read through its original type alone: only that type is in every component that holds the field, and a
     * union writes its nulls there.
     */
    private static AbstractSchemaNode witnessColumn(AbstractSchemaNode node) {
        return oneColumn(node, false);
    }

    private static AbstractSchemaNode oneColumn(AbstractSchemaNode node, boolean wholeUnion) {
        if (node instanceof ObjectSchemaNode object) {
            ObjectSchemaNode clipped = new ObjectSchemaNode();
            int first = firstColumnChild(object);
            if (first == MAP_FIELD_NAME_INDEX) {
                clipped.addChild(first, object.getMapNode().clip(List.of()));
            } else {
                clipped.addNullWitness(first, witnessColumn(object.getChild(first)));
            }
            return clipped;
        }
        if (node instanceof AbstractCollectionSchemaNode collection) {
            AbstractCollectionSchemaNode clipped = AbstractCollectionSchemaNode.create(collection.getTypeTag());
            clipped.setItemNode(oneColumn(collection.getItemNode(), wholeUnion));
            return clipped;
        }
        if (!wholeUnion && node instanceof UnionSchemaNode union) {
            return oneColumn(union.getOriginalType(), false);
        }
        return node;
    }

    @Override
    public AbstractSchemaNode visit(AbstractCollectionType collectionType, AbstractSchemaNode arg) {
        // We check only if arg is a collection to include both array and multiset
        if (!arg.isCollection() && isNotCompatible(collectionType, arg)) {
            // As for an object: a null here must answer an index into it with null, so keep a column that shows it
            return readNullAncestors && arg.getTypeTag() != ATypeTag.MISSING ? anyColumn(arg)
                    : MissingFieldSchemaNode.INSTANCE;
        }

        ATypeTag typeTag = arg.isCollection() ? arg.getTypeTag() : ATypeTag.ARRAY;
        AbstractCollectionSchemaNode collectionNode = getActualNode(arg, typeTag, AbstractCollectionSchemaNode.class);
        AbstractSchemaNode newItemNode = collectionType.getItemType().accept(this, collectionNode.getItemNode());
        if (readNullAncestors && newItemNode == MissingFieldSchemaNode.INSTANCE) {
            // No requested item column here, as in a collection only ever empty, but it may be null or empty itself
            newItemNode = witnessColumn(collectionNode.getItemNode());
        }
        AbstractCollectionSchemaNode clippedCollectionNode =
                AbstractCollectionSchemaNode.create(collectionType.getTypeTag());
        clippedCollectionNode.setItemNode(newItemNode);
        if (readNullAncestors && arg instanceof UnionSchemaNode union) {
            return withOtherTypes(union, collectionNode, clippedCollectionNode);
        }
        return clippedCollectionNode;
    }

    /**
     * Puts {@code read}, the clipping of a union's type {@code readType}, back in a union with one column of each of its
     * other types. A union writes its nulls in its original type, and a value of one type shows as null in the columns
     * of its others, so read alone, one type turns the union's nulls into missing, and its values of other types, into
     * nulls.
     */
    private static AbstractSchemaNode withOtherTypes(UnionSchemaNode union, AbstractSchemaNode readType,
            AbstractSchemaNode read) {
        AbstractSchemaNode originalType = union.getOriginalType();
        List<AbstractSchemaNode> others = new ArrayList<>();
        if (originalType != readType) {
            others.add(read);
        }
        for (AbstractSchemaNode type : union.getChildren().values()) {
            if (type != readType && type != originalType) {
                others.add(witnessColumn(type));
            }
        }
        return UnionSchemaNode.clipped(originalType == readType ? read : witnessColumn(originalType), others);
    }

    @Override
    public AbstractSchemaNode visit(AUnionType unionType, AbstractSchemaNode arg) {
        return arg;
    }

    @Override
    public AbstractSchemaNode visitFlat(IAType flatType, AbstractSchemaNode arg) {
        if (ignoreFlatType || flatType.getTypeTag() == ATypeTag.ANY) {
            return arg;
        } else if (isNotCompatible(flatType, arg)) {
            return getNonCompatibleNumericNodeIfAny(flatType, arg);
        }
        return getActualNode(arg, flatType.getTypeTag(), PrimitiveSchemaNode.class);
    }

    private AbstractSchemaNode getNonCompatibleNumericNodeIfAny(IAType flatType, AbstractSchemaNode arg) {
        if (isNumeric(flatType.getTypeTag()) && isNumeric(arg.getTypeTag())) {
            // This will be reconciled by the filter accessor
            return arg;
        } else if (arg.getTypeTag() == ATypeTag.UNION) {
            UnionSchemaNode unionNode = (UnionSchemaNode) arg;
            return unionNode.getNumericChildOrMissing(flatType.getTypeTag());
        }

        return MissingFieldSchemaNode.INSTANCE;
    }

    /** Serializes a requested name to the untagged UTF-8 form the key column stores, for byte-level comparison. */
    private IValueReference serializeName(String fieldName) throws HyracksDataException {
        ArrayBackedValueStorage storage = new ArrayBackedValueStorage();
        mutableString.setValue(fieldName);
        stringSerDer.serialize(mutableString, storage.getDataOutput());
        return storage;
    }

    private <T extends AbstractSchemaNode> T getActualNode(AbstractSchemaNode node, ATypeTag typeTag, Class<T> clazz) {
        if (node.getTypeTag() == typeTag) {
            return clazz.cast(node);
        } else {
            //Then it is a union (as we check for incompatibility before we call this method)
            UnionSchemaNode unionNode = (UnionSchemaNode) node;
            return clazz.cast(unionNode.getChild(typeTag));
        }
    }

    private boolean isNotCompatible(IAType requestedType, AbstractSchemaNode schemaNode) {
        if (schemaNode.getTypeTag() == ATypeTag.MISSING) {
            return true;
        }
        ATypeTag requestedTypeTag = requestedType.getTypeTag();
        if (requestedTypeTag != schemaNode.getTypeTag()) {
            if (schemaNode.getTypeTag() != ATypeTag.UNION) {
                warn(requestedType, schemaNode);
                return true;
            }
            // Handle union
            UnionSchemaNode unionNode = (UnionSchemaNode) schemaNode;
            return notInUnion(requestedType, unionNode)
                    || isNumeric(requestedTypeTag) && unionContainsMultipleNumeric(schemaNode);
        }
        return unionContainsMultipleNumeric(schemaNode);
    }

    private boolean notInUnion(IAType requestedType, UnionSchemaNode unionNode) {
        for (AbstractSchemaNode unionChildNode : unionNode.getChildren().values()) {
            if (unionChildNode.getTypeTag() == ATypeTag.MISSING) {
                continue;
            }
            warn(requestedType, unionChildNode);
        }
        return !unionNode.getChildren().containsKey(requestedType.getTypeTag());
    }

    private void warn(IAType requestedType, AbstractSchemaNode schemaNode) {
        if (ATypeHierarchy.isCompatible(requestedType.getTypeTag(), schemaNode.getTypeTag())) {
            return;
        }
        if (warningCollector.shouldWarn() && functionCallInfoMap.containsKey(requestedType.getTypeName())) {
            Warning warning = functionCallInfoMap.get(requestedType.getTypeName())
                    .createWarning(requestedType.getTypeTag(), schemaNode.getTypeTag());
            if (warning != null) {
                warningCollector.warn(warning);
            }
        }
    }

    private boolean unionContainsMultipleNumeric(AbstractSchemaNode schemaNode) {
        if (schemaNode.getTypeTag() == ATypeTag.UNION) {
            UnionSchemaNode unionNode = (UnionSchemaNode) schemaNode;
            return unionNode.getNumberOfNumericChildren() > 1;
        }
        return false;
    }

    private static boolean isNumeric(ATypeTag typeTag) {
        return ATypeHierarchy.getTypeDomain(typeTag) == ATypeHierarchy.Domain.NUMERIC;
    }
}
