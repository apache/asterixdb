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
package org.apache.asterix.sketch.evaluators;

import org.apache.asterix.om.functions.IFunctionCollection;
import org.apache.asterix.om.functions.IFunctionRegistrant;
import org.apache.asterix.sketch.aggregates.GlobalSqlKllSketchAggregateDescriptor;
import org.apache.asterix.sketch.aggregates.GlobalSqlThetaSketchAggregateDescriptor;
import org.apache.asterix.sketch.aggregates.ScalarSqlKllSketchAggregateDescriptor;
import org.apache.asterix.sketch.aggregates.ScalarSqlThetaSketchAggregateDescriptor;
import org.apache.asterix.sketch.aggregates.SqlKllSketchAggregateDescriptor;
import org.apache.asterix.sketch.aggregates.SqlThetaSketchAggregateDescriptor;
import org.apache.asterix.sketch.evaluators.functions.KllPercentileDescriptor;
import org.apache.asterix.sketch.evaluators.functions.ThetaEstimateDescriptor;

public class SketchFunctionRegistrant implements IFunctionRegistrant {

    private static final long serialVersionUID = 1L;

    @Override
    public void register(IFunctionCollection fc) {
        fc.add(SqlThetaSketchAggregateDescriptor.FACTORY);
        fc.add(GlobalSqlThetaSketchAggregateDescriptor.FACTORY);
        fc.add(ScalarSqlThetaSketchAggregateDescriptor.FACTORY);
        fc.add(ThetaEstimateDescriptor.FACTORY);
        fc.add(SqlKllSketchAggregateDescriptor.FACTORY);
        fc.add(GlobalSqlKllSketchAggregateDescriptor.FACTORY);
        fc.add(ScalarSqlKllSketchAggregateDescriptor.FACTORY);
        fc.add(KllPercentileDescriptor.FACTORY);
        fc.add(KllPercentileDescriptor.ARRAY_FACTORY);
    }
}
