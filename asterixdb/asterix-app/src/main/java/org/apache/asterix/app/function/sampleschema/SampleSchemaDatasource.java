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
package org.apache.asterix.app.function.sampleschema;

import org.apache.asterix.common.cluster.IClusterStateManager;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.external.api.IDataParserFactory;
import org.apache.asterix.external.parser.factory.JSONDataParserFactory;
import org.apache.asterix.metadata.api.IDatasourceFunction;
import org.apache.asterix.metadata.declared.FunctionDataSource;
import org.apache.asterix.metadata.declared.MetadataProvider;
import org.apache.asterix.om.types.ARecordType;
import org.apache.hyracks.algebricks.common.constraints.AlgebricksAbsolutePartitionConstraint;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.properties.INodeDomain;
import org.apache.hyracks.api.dataflow.value.IBinaryComparatorFactory;
import org.apache.hyracks.dataflow.std.file.IFileSplitProvider;

public class SampleSchemaDatasource extends FunctionDataSource {
    private final String database;
    private final DataverseName dataverse;
    private final String collection;
    private final IFileSplitProvider splitProvider;
    private final IBinaryComparatorFactory[] comparatorFactories;
    private final AlgebricksAbsolutePartitionConstraint constraint;
    private final int numPrimaryKeys;
    private final ARecordType itemType;

    SampleSchemaDatasource(INodeDomain domain, String database, DataverseName dataverse, String collection,
            IFileSplitProvider splitProvider, IBinaryComparatorFactory[] comparatorFactories,
            AlgebricksAbsolutePartitionConstraint constraint, int numPrimaryKeys, ARecordType itemType)
            throws AlgebricksException {
        super(createDataSourceId(SampleSchemaRewriter.SAMPLE_SCHEMA), SampleSchemaRewriter.SAMPLE_SCHEMA, domain);
        this.database = database;
        this.dataverse = dataverse;
        this.collection = collection;
        this.splitProvider = splitProvider;
        this.comparatorFactories = comparatorFactories;
        this.constraint = constraint;
        this.numPrimaryKeys = numPrimaryKeys;
        this.itemType = itemType;
    }

    @Override
    protected AlgebricksAbsolutePartitionConstraint getLocations(IClusterStateManager csm, MetadataProvider md) {
        return constraint;
    }

    /**
     * One node runs the function, but only to ask the CC, which merges the samples of every node: the function
     * returns a single schema, so running it on every node would return one partial schema per node.
     */
    @Override
    protected IDatasourceFunction createFunction(MetadataProvider metadataProvider,
            AlgebricksAbsolutePartitionConstraint locations) {
        return new SampleSchemaFunction(AlgebricksAbsolutePartitionConstraint.randomLocation(locations.getLocations()),
                database, dataverse, collection, splitProvider, comparatorFactories, numPrimaryKeys, itemType);
    }

    @Override
    protected boolean sameFunctionDatasource(FunctionDataSource other) {
        return false;
    }

    /**
     * The schema is emitted as JSON text, and the default ADM parser does not unescape field names, so a field name
     * containing a quote or backslash would come back with its escape characters.
     */
    @Override
    protected IDataParserFactory createDataParserFactory() {
        return new JSONDataParserFactory();
    }
}
