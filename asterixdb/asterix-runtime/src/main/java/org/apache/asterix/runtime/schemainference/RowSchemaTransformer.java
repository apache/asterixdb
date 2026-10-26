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
package org.apache.asterix.runtime.schemainference;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;

import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.schemainference.collection.AbstractRowCollectionSchemaNode;
import org.apache.asterix.runtime.schemainference.collection.ArrayRowSchemaNode;
import org.apache.asterix.runtime.schemainference.collection.GenericListRowSchemaNode;
import org.apache.asterix.runtime.schemainference.collection.MultisetRowSchemaNode;
import org.apache.asterix.runtime.schemainference.lazy.IObjectRowSchemaNodeVisitor;
import org.apache.asterix.runtime.schemainference.lazy.metadata.RowFieldNamesDictionary;
import org.apache.asterix.runtime.schemainference.primitive.PrimitiveRowSchemaNode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.hyracks.data.std.primitive.IntegerPointable;

import it.unimi.dsi.fastutil.ints.IntList;

public class RowSchemaTransformer implements IObjectRowSchemaNodeVisitor<AbstractRowSchemaNode, AbstractRowSchemaNode> {

    private final RowMetadata rowMetadata;
    private final ObjectRowSchemaNode root;
    private AbstractRowSchemaNestedNode currentParent;

    public void setToMergeFieldNamesDictionary(RowFieldNamesDictionary toMergeFieldNamesDictionary) {
        this.toMergeFieldNamesDictionary = toMergeFieldNamesDictionary;
    }

    private RowFieldNamesDictionary toMergeFieldNamesDictionary;

    public ObjectRowSchemaNode getRoot() {
        return root;
    }

    public RowSchemaTransformer(RowMetadata rowMetadata, ObjectRowSchemaNode root) {
        this.rowMetadata = rowMetadata;
        this.root = root;
    }

    /**
     * Transform a tuple in row format into columns
     *
     * @param toMergeRoot record pointable
     * @return the estimated size (possibly overestimated) of the primary key(s) columns
     */

    /**
     * Merges a tree serialized by {@link RowMetadata#serializeRowMetadata()}: a field-names offset, the field-name
     * dictionary, then the root node.
     */
    public void transform(IValueReference serializedRowMetadata) throws HyracksDataException {
        transform(serializedRowMetadata.getByteArray(), serializedRowMetadata.getStartOffset(),
                serializedRowMetadata.getLength());
    }

    public void transform(byte[] data, int start, int length) throws HyracksDataException {
        int fieldNamesStart = start + IntegerPointable.getInteger(data, start);
        DataInput input = new DataInputStream(
                new ByteArrayInputStream(data, fieldNamesStart, length - (fieldNamesStart - start)));
        try {
            setToMergeFieldNamesDictionary(RowFieldNamesDictionary.deserialize(input));
            transform((ObjectRowSchemaNode) AbstractRowSchemaNode.deserialize(input));
        } catch (IOException e) {
            throw HyracksDataException.create(e);
        }
    }

    public int transform(ObjectRowSchemaNode toMergeRoot) throws HyracksDataException {
        int primaryKeysLength = 0;
        toMergeRoot.accept(this, root);
        return primaryKeysLength;
    }

    @Override
    public AbstractRowSchemaNode visit(ObjectRowSchemaNode toMergeRoot, AbstractRowSchemaNode mainRoot)
            throws HyracksDataException {
        rowMetadata.enterNode(currentParent, mainRoot);
        AbstractRowSchemaNestedNode previousParent = currentParent;

        ObjectRowSchemaNode objectNode = (ObjectRowSchemaNode) mainRoot;
        currentParent = objectNode;
        IntList fieldNameIndexes = toMergeRoot.getChildrenFieldNameIndexes();
        for (int i = 0; i < toMergeRoot.getNumberOfChildren(); i++) {
            int index = fieldNameIndexes.getInt(i);
            IValueReference fieldName = this.toMergeFieldNamesDictionary.getFieldName(index);
            AbstractRowSchemaNode child = toMergeRoot.getChild(index);
            ATypeTag childTypeTag = child.getTypeTag();
            if (childTypeTag == ATypeTag.UNION) {
                UnionRowSchemaNode unionChild = (UnionRowSchemaNode) child;
                unionChild.setFieldName(fieldName);
                unionChild.accept(this, mainRoot);
            } else if (childTypeTag != ATypeTag.MISSING) {
                //Only write actual field values (including NULL) but ignore MISSING fields
                AbstractRowSchemaNode childNode =
                        objectNode.getOrCreateChild(fieldName, childTypeTag, rowMetadata, child.isOptional());
                acceptActualNode(new GenericListRowSchemaNode(childTypeTag, child), childNode);
            }
        }
        rowMetadata.exitNode(mainRoot);
        currentParent = previousParent;
        return null;
    }

    @Override
    public AbstractRowSchemaNode visit(MultisetRowSchemaNode toMergeRoot, AbstractRowSchemaNode mainRoot)
            throws HyracksDataException {
        rowMetadata.enterNode(currentParent, mainRoot);
        AbstractRowSchemaNestedNode previousParent = currentParent;

        AbstractRowCollectionSchemaNode collectionNode = (AbstractRowCollectionSchemaNode) mainRoot;
        //the level at which an item is missing
        currentParent = collectionNode;
        int numberOfChildren;

        if (toMergeRoot.getItemTypeTag() == ATypeTag.UNION) {
            AbstractRowSchemaNode unionItem = toMergeRoot.getItemNode();
            numberOfChildren = unionItem.getNumberOfChildren();
            ArrayList<AbstractRowSchemaNode> unionChildren = ((UnionRowSchemaNode) unionItem).getChildrenList();

            for (AbstractRowSchemaNode child : unionChildren) {
                ATypeTag childTypeTag = child.getTypeTag();
                AbstractRowSchemaNode childNode = collectionNode.getOrCreateItem(childTypeTag, rowMetadata);
                acceptActualNode(new GenericListRowSchemaNode(childTypeTag, child), childNode);
                /*
                 * The array item may change (e.g., BIGINT --> UNION). Thus, new items would be considered as missing
                 */
            }
        } else {
            numberOfChildren = 1;
            AbstractRowSchemaNode primItem = toMergeRoot.getItemNode();
            ATypeTag childTypeTag = primItem.getTypeTag();
            AbstractRowSchemaNode childNode = collectionNode.getOrCreateItem(childTypeTag, rowMetadata);
            acceptActualNode(new GenericListRowSchemaNode(childTypeTag, primItem), childNode);
        }

        rowMetadata.exitCollectionNode(collectionNode, numberOfChildren);
        currentParent = previousParent;
        return null;
    }

    @Override
    public AbstractRowSchemaNode visit(ArrayRowSchemaNode toMergeRoot, AbstractRowSchemaNode mainRoot)
            throws HyracksDataException {
        rowMetadata.enterNode(currentParent, mainRoot);
        AbstractRowSchemaNestedNode previousParent = currentParent;

        AbstractRowCollectionSchemaNode collectionNode = (AbstractRowCollectionSchemaNode) mainRoot;
        //the level at which an item is missing
        currentParent = collectionNode;
        int numberOfChildren;
        if (toMergeRoot.getItemTypeTag() == ATypeTag.UNION) {
            AbstractRowSchemaNode unionItem = toMergeRoot.getItemNode();
            numberOfChildren = unionItem.getNumberOfChildren();
            ArrayList<AbstractRowSchemaNode> unionChildren = ((UnionRowSchemaNode) unionItem).getChildrenList();

            for (AbstractRowSchemaNode child : unionChildren) {
                ATypeTag childTypeTag = child.getTypeTag();
                AbstractRowSchemaNode childNode = collectionNode.getOrCreateItem(childTypeTag, rowMetadata);
                acceptActualNode(new GenericListRowSchemaNode(childTypeTag, child), childNode);
                /*
                 * The array item may change (e.g., BIGINT --> UNION). Thus, new items would be considered as missing
                 */
            }
        } else {
            numberOfChildren = 1;
            AbstractRowSchemaNode primItem = toMergeRoot.getItemNode();
            ATypeTag childTypeTag = primItem.getTypeTag();
            AbstractRowSchemaNode childNode = collectionNode.getOrCreateItem(childTypeTag, rowMetadata);
            acceptActualNode(new GenericListRowSchemaNode(childTypeTag, primItem), childNode);
        }

        rowMetadata.exitCollectionNode(collectionNode, numberOfChildren);
        currentParent = previousParent;
        return null;
    }

    @Override
    public AbstractRowSchemaNode visit(UnionRowSchemaNode toMergeRoot, AbstractRowSchemaNode mainRoot)
            throws HyracksDataException {
        rowMetadata.enterNode(currentParent, mainRoot);
        AbstractRowSchemaNestedNode previousParent = currentParent;

        ObjectRowSchemaNode objectNode = (ObjectRowSchemaNode) mainRoot;
        currentParent = objectNode;
        ArrayList<AbstractRowSchemaNode> unionChildren = toMergeRoot.getChildrenList();

        for (AbstractRowSchemaNode unionChildNode : unionChildren) {
            IValueReference fieldName = toMergeRoot.getFieldName();
            ATypeTag unionChildTypeTag = unionChildNode.getTypeTag();
            if (unionChildTypeTag != ATypeTag.MISSING) {
                AbstractRowSchemaNode childNode = objectNode.getOrCreateChild(fieldName, unionChildTypeTag, rowMetadata,
                        unionChildNode.isOptional());
                acceptActualNode(new GenericListRowSchemaNode(unionChildTypeTag, unionChildNode), childNode);
            }
        }

        rowMetadata.exitNode(mainRoot);
        currentParent = previousParent;
        return null;
    }

    @Override
    public AbstractRowSchemaNode visit(PrimitiveRowSchemaNode toMergeRoot, AbstractRowSchemaNode mainRoot)
            throws HyracksDataException {

        return null;
    }

    @Override
    public AbstractRowSchemaNode visit(AbstractRowCollectionSchemaNode collectionNode, AbstractRowSchemaNode mainRoot)
            throws HyracksDataException {
        return null;
    }

    private void acceptActualNode(AbstractRowSchemaNode nodeToAdd, AbstractRowSchemaNode node)
            throws HyracksDataException {
        if (node.getTypeTag() == ATypeTag.UNION) {
            rowMetadata.enterNode(currentParent, node);
            AbstractRowSchemaNestedNode previousParent = currentParent;

            UnionRowSchemaNode unionNode = (UnionRowSchemaNode) node;
            currentParent = unionNode;

            ATypeTag childTypeTag = nodeToAdd.getTypeTag();
            AbstractRowSchemaNode actualNode;
            if (childTypeTag == ATypeTag.MISSING) {
                actualNode = unionNode.getOriginalType();
            } else {
                actualNode = unionNode.getOrCreateChild(childTypeTag, rowMetadata, nodeToAdd.isOptional());
            }
            nodeToAdd.accept(this, actualNode);

            currentParent = previousParent;
            rowMetadata.exitNode(node);
        } else {
            nodeToAdd.accept(this, node);
        }
    }

}
