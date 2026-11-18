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
package org.apache.asterix.test.external_dataset.deltalake;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hyracks.api.util.IoUtil;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;

import io.delta.standalone.DeltaLog;
import io.delta.standalone.Operation;
import io.delta.standalone.OptimisticTransaction;
import io.delta.standalone.actions.Action;
import io.delta.standalone.actions.AddFile;
import io.delta.standalone.actions.Metadata;
import io.delta.standalone.actions.RemoveFile;
import io.delta.standalone.types.IntegerType;
import io.delta.standalone.types.LongType;
import io.delta.standalone.types.StringType;
import io.delta.standalone.types.StructField;
import io.delta.standalone.types.StructType;
import io.delta.standalone.types.TimestampType;

public class DeltaTableGenerator {
    public static final String DELTA_GEN_BASEDIR = "target" + File.separatorChar + "generated_delta_files";
    public static final String DELTA_EMPTY_TABLE =
            "target" + File.separatorChar + "generated_delta_files" + File.separatorChar + "empty_delta_table";
    public static final String DELTA_MODIFIED_TABLE =
            "target" + File.separatorChar + "generated_delta_files" + File.separatorChar + "modified_delta_table";
    public static final String DELTA_MULTI_FILE_TABLE =
            "target" + File.separatorChar + "generated_delta_files" + File.separatorChar + "multiple_file_delta_table";
    public static final String DELTA_FILE_SIZE_ONE =
            "target" + File.separatorChar + "generated_delta_files" + File.separatorChar + "delta_file_size_one";
    public static final String DELTA_FILE_SIZE_NINE =
            "target" + File.separatorChar + "generated_delta_files" + File.separatorChar + "delta_file_size_nine";
    public static final String DELTA_PARTITIONED_TABLE =
            "target" + File.separatorChar + "generated_delta_files" + File.separatorChar + "partitioned_delta_table";
    public static final String DELTA_TIMESTAMP_PARTITIONED_TABLE = "target" + File.separatorChar
            + "generated_delta_files" + File.separatorChar + "timestamp_partitioned_delta_table";
    public static final String DELTA_SUB_MS_PARTITIONED_TABLE =
            "target" + File.separatorChar + "generated_delta_files" + File.separatorChar + "delta_sub_ms_partitioned";

    public static void prepareDeltaTableContainer(Configuration conf) {
        File basePath = new File(".");
        cleanBinaryDirectory(basePath, DELTA_GEN_BASEDIR);
        prepareMultipleFilesTable(conf);
        prepareModifiedTable(conf);
        prepareEmptyTable(conf);
        prepareFileSizeOne(conf);
        prepareFileSizeNine(conf);
        preparePartitionedTable(conf);
        prepareTimestampPartitionedTable(conf);
        prepareSubMsPartitionedTable(conf);
    }

    public static void cleanBinaryDirectory(File localDataRoot, String binaryFilesPath) {
        try {
            File destPath = new File(localDataRoot, binaryFilesPath);
            //Delete old generated files
            if (destPath.exists()) {
                IoUtil.delete(destPath);
            }
            //Create new directory
            Files.createDirectory(Paths.get(destPath.getAbsolutePath()));
        } catch (IOException e) {

        }

    }

    public static void prepareEmptyTable(Configuration conf) {
        List<Action> actions = List.of();
        DeltaLog log = DeltaLog.forTable(conf, DELTA_EMPTY_TABLE);
        OptimisticTransaction txn = log.startTransaction();
        Metadata metaData = txn.metadata().copyBuilder().partitionColumns(new ArrayList<>())
                .schema(new StructType().add(new StructField("id", new IntegerType(), true))
                        .add(new StructField("data", new StringType(), true)))
                .build();
        txn.updateMetadata(metaData);
        txn.commit(actions, new Operation(Operation.Name.CREATE_TABLE), "deltalake-table-create");
    }

    public static void prepareModifiedTable(Configuration conf) {
        Schema schema = SchemaBuilder.record("MyRecord").fields().requiredInt("id").requiredString("data").endRecord();
        try {
            Path path = new Path(DELTA_MODIFIED_TABLE, "firstFile.parquet");
            ParquetWriter<GenericData.Record> writer =
                    AvroParquetWriter.<GenericData.Record> builder(path).withConf(conf).withSchema(schema).build();

            List<GenericData.Record> fileFirstSnapshotRecords = List.of(new GenericData.Record(schema),
                    new GenericData.Record(schema), new GenericData.Record(schema));
            List<GenericData.Record> fileSecondSnapshotRecords = List.of(new GenericData.Record(schema));

            fileFirstSnapshotRecords.get(0).put("id", 0);
            fileFirstSnapshotRecords.get(0).put("data", "vibrant_mclean");

            fileFirstSnapshotRecords.get(1).put("id", 1);
            fileFirstSnapshotRecords.get(1).put("data", "frosty_wilson");

            fileFirstSnapshotRecords.get(2).put("id", 2);
            fileFirstSnapshotRecords.get(2).put("data", "serene_kirby");

            fileSecondSnapshotRecords.get(0).put("id", 2);
            fileSecondSnapshotRecords.get(0).put("data", "serene_kirby");

            for (GenericData.Record record : fileFirstSnapshotRecords) {
                writer.write(record);
            }

            FileSystem fs = FileSystem.getLocal(conf);
            writer.close();
            long size = fs.getFileStatus(path).getLen();

            List<Action> actions = List.of(new AddFile("firstFile.parquet", new HashMap<>(), size,
                    System.currentTimeMillis(), true, null, null));
            DeltaLog log = DeltaLog.forTable(conf, DELTA_MODIFIED_TABLE);
            OptimisticTransaction txn = log.startTransaction();
            Metadata metaData = txn.metadata().copyBuilder().partitionColumns(new ArrayList<>())
                    .schema(new StructType().add(new StructField("id", new IntegerType(), true))
                            .add(new StructField("data", new StringType(), true)))
                    .build();
            txn.updateMetadata(metaData);
            txn.commit(actions, new Operation(Operation.Name.CREATE_TABLE), "deltalake-table-create");

            Path path2 = new Path(DELTA_MODIFIED_TABLE, "secondFile.parquet");
            ParquetWriter<GenericData.Record> writer2 =
                    AvroParquetWriter.<GenericData.Record> builder(path2).withConf(conf).withSchema(schema).build();

            for (GenericData.Record record : fileSecondSnapshotRecords) {
                writer2.write(record);
            }
            writer2.close();
            long size2 = fs.getFileStatus(path2).getLen();
            AddFile addFile = new AddFile("firstFile.parquet", new HashMap<>(), size, System.currentTimeMillis(), true,
                    null, null);
            RemoveFile removeFile = addFile.remove();
            List<Action> actions3 = List.of(removeFile, new AddFile("secondFile.parquet", new HashMap<>(), size2,
                    System.currentTimeMillis(), true, null, null));
            OptimisticTransaction txn3 = log.startTransaction();
            txn3.commit(actions3, new Operation(Operation.Name.DELETE), "deltalake-table-delete");

        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static void prepareMultipleFilesTable(Configuration conf) {
        Schema schema = SchemaBuilder.record("MyRecord").fields().requiredInt("id").requiredString("name")
                .requiredString("age").endRecord();
        try {
            Path path = new Path(DELTA_MULTI_FILE_TABLE, "firstFile.parquet");
            ParquetWriter<GenericData.Record> writer =
                    AvroParquetWriter.<GenericData.Record> builder(path).withConf(conf).withSchema(schema).build();

            List<GenericData.Record> fileFirstSnapshotRecords = List.of(new GenericData.Record(schema),
                    new GenericData.Record(schema), new GenericData.Record(schema));
            List<GenericData.Record> fileSecondSnapshotRecords = List.of(new GenericData.Record(schema));

            fileFirstSnapshotRecords.get(0).put("id", 0);
            fileFirstSnapshotRecords.get(0).put("name", "Cooper");
            fileFirstSnapshotRecords.get(0).put("age", "42");

            fileFirstSnapshotRecords.get(1).put("id", 1);
            fileFirstSnapshotRecords.get(1).put("name", "Murphy");
            fileFirstSnapshotRecords.get(1).put("age", "16");

            fileFirstSnapshotRecords.get(2).put("id", 2);
            fileFirstSnapshotRecords.get(2).put("name", "Mann");
            fileFirstSnapshotRecords.get(2).put("age", "45");

            fileSecondSnapshotRecords.get(0).put("id", 3);
            fileSecondSnapshotRecords.get(0).put("name", "Brand");
            fileSecondSnapshotRecords.get(0).put("age", "35");

            for (GenericData.Record record : fileFirstSnapshotRecords) {
                writer.write(record);
            }

            FileSystem fs = FileSystem.getLocal(conf);
            writer.close();
            long size = fs.getFileStatus(path).getLen();

            List<Action> actions = List.of(new AddFile("firstFile.parquet", new HashMap<>(), size,
                    System.currentTimeMillis(), true, null, null));
            DeltaLog log = DeltaLog.forTable(conf, DELTA_MULTI_FILE_TABLE);
            OptimisticTransaction txn = log.startTransaction();
            Metadata metaData = txn.metadata().copyBuilder().partitionColumns(new ArrayList<>())
                    .schema(new StructType().add(new StructField("id", new IntegerType(), true))
                            .add(new StructField("name", new StringType(), true))
                            .add(new StructField("age", new StringType(), true)))
                    .build();
            txn.updateMetadata(metaData);
            txn.commit(actions, new Operation(Operation.Name.CREATE_TABLE), "deltalake-table-create");

            Path path2 = new Path(DELTA_MULTI_FILE_TABLE, "secondFile.parquet");
            ParquetWriter<GenericData.Record> writer2 =
                    AvroParquetWriter.<GenericData.Record> builder(path2).withConf(conf).withSchema(schema).build();

            for (GenericData.Record record : fileSecondSnapshotRecords) {
                writer2.write(record);
            }

            writer2.close();
            long size2 = fs.getFileStatus(path2).getLen();

            List<Action> actions2 = List.of(new AddFile("secondFile.parquet", new HashMap<>(), size2,
                    System.currentTimeMillis(), true, null, null));
            OptimisticTransaction txn2 = log.startTransaction();
            txn2.commit(actions2, new Operation(Operation.Name.WRITE), "deltalake-table-create");

        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static void prepareFileSizeOne(Configuration conf) {
        Schema schema = SchemaBuilder.record("MyRecord").fields().requiredInt("id").requiredString("name").endRecord();
        try {
            Path path = new Path(DELTA_FILE_SIZE_ONE, "firstFile.parquet");
            ParquetWriter<GenericData.Record> writer =
                    AvroParquetWriter.<GenericData.Record> builder(path).withConf(conf).withSchema(schema).build();

            List<GenericData.Record> fileFirstSnapshotRecords = List.of(new GenericData.Record(schema));

            fileFirstSnapshotRecords.get(0).put("id", 0);
            fileFirstSnapshotRecords.get(0).put("name", "Cooper");

            for (GenericData.Record record : fileFirstSnapshotRecords) {
                writer.write(record);
            }
            FileSystem fs = FileSystem.getLocal(conf);
            writer.close();
            long size = fs.getFileStatus(path).getLen();

            List<Action> actions = List.of(new AddFile("firstFile.parquet", new HashMap<>(), size,
                    System.currentTimeMillis(), true, null, null));
            DeltaLog log = DeltaLog.forTable(conf, DELTA_FILE_SIZE_ONE);
            OptimisticTransaction txn = log.startTransaction();
            Metadata metaData = txn.metadata().copyBuilder().partitionColumns(new ArrayList<>())
                    .schema(new StructType().add(new StructField("id", new IntegerType(), true))
                            .add(new StructField("name", new StringType(), true)))
                    .build();
            txn.updateMetadata(metaData);
            txn.commit(actions, new Operation(Operation.Name.CREATE_TABLE), "deltalake-table-create");

        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static void prepareFileSizeNine(Configuration conf) {
        Schema schema = SchemaBuilder.record("MyRecord").fields().requiredInt("id").requiredString("name").endRecord();
        try {
            Path path = new Path(DELTA_FILE_SIZE_NINE, "firstFile.parquet");
            ParquetWriter<GenericData.Record> writer =
                    AvroParquetWriter.<GenericData.Record> builder(path).withConf(conf).withSchema(schema).build();

            List<GenericData.Record> fileFirstSnapshotRecords = List.of(new GenericData.Record(schema));
            List<GenericData.Record> fileSecondSnapshotRecords = List.of(new GenericData.Record(schema));
            List<GenericData.Record> fileThirdSnapshotRecords = List.of(new GenericData.Record(schema));
            List<GenericData.Record> fileFourthSnapshotRecords = List.of(new GenericData.Record(schema));
            List<GenericData.Record> fileFifthSnapshotRecords = List.of(new GenericData.Record(schema));
            List<GenericData.Record> fileSixthSnapshotRecords = List.of(new GenericData.Record(schema));
            List<GenericData.Record> fileSeventhSnapshotRecords = List.of(new GenericData.Record(schema));
            List<GenericData.Record> fileEightSnapshotRecords = List.of(new GenericData.Record(schema));
            List<GenericData.Record> fileNineSnapshotRecords = List.of(new GenericData.Record(schema));

            List<List<GenericData.Record>> allSnapshotRecords =
                    List.of(fileFirstSnapshotRecords, fileSecondSnapshotRecords, fileThirdSnapshotRecords,
                            fileFourthSnapshotRecords, fileFifthSnapshotRecords, fileSixthSnapshotRecords,
                            fileSeventhSnapshotRecords, fileEightSnapshotRecords, fileNineSnapshotRecords);

            fileFirstSnapshotRecords.get(0).put("id", 0);
            fileFirstSnapshotRecords.get(0).put("name", "Cooper");

            fileSecondSnapshotRecords.get(0).put("id", 1);
            fileSecondSnapshotRecords.get(0).put("name", "Adam");

            fileThirdSnapshotRecords.get(0).put("id", 2);
            fileThirdSnapshotRecords.get(0).put("name", "Third");

            fileFourthSnapshotRecords.get(0).put("id", 3);
            fileFourthSnapshotRecords.get(0).put("name", "Fourth");

            fileFifthSnapshotRecords.get(0).put("id", 4);
            fileFifthSnapshotRecords.get(0).put("name", "Five");

            fileSixthSnapshotRecords.get(0).put("id", 5);
            fileSixthSnapshotRecords.get(0).put("name", "Six");

            fileSeventhSnapshotRecords.get(0).put("id", 6);
            fileSeventhSnapshotRecords.get(0).put("name", "Seven");

            fileEightSnapshotRecords.get(0).put("id", 7);
            fileEightSnapshotRecords.get(0).put("name", "Eight");

            fileNineSnapshotRecords.get(0).put("id", 8);
            fileNineSnapshotRecords.get(0).put("name", "Nine");

            for (GenericData.Record record : fileFirstSnapshotRecords) {
                writer.write(record);
            }

            FileSystem fs = FileSystem.getLocal(conf);
            writer.close();
            long size = fs.getFileStatus(path).getLen();

            List<Action> actions = List.of(new AddFile("firstFile.parquet", new HashMap<>(), size,
                    System.currentTimeMillis(), true, null, null));
            DeltaLog log = DeltaLog.forTable(conf, DELTA_FILE_SIZE_NINE);
            OptimisticTransaction txn = log.startTransaction();
            Metadata metaData = txn.metadata().copyBuilder().partitionColumns(new ArrayList<>())
                    .schema(new StructType().add(new StructField("id", new IntegerType(), true))
                            .add(new StructField("name", new StringType(), true)))
                    .build();
            txn.updateMetadata(metaData);
            txn.commit(actions, new Operation(Operation.Name.CREATE_TABLE), "deltalake-table-create");

            for (int i = 2; i <= 9; i++) {
                Path path2 = new Path(DELTA_FILE_SIZE_NINE, "File" + i + ".parquet");
                ParquetWriter<GenericData.Record> writer2 =
                        AvroParquetWriter.<GenericData.Record> builder(path2).withConf(conf).withSchema(schema).build();

                for (GenericData.Record record : allSnapshotRecords.get(i - 1)) {
                    writer2.write(record);
                }

                writer2.close();
                long size2 = fs.getFileStatus(path2).getLen();

                List<Action> actions2 = List.of(new AddFile("File" + i + ".parquet", new HashMap<>(), size2,
                        System.currentTimeMillis(), true, null, null));

                OptimisticTransaction txn2 = log.startTransaction();
                txn2.commit(actions2, new Operation(Operation.Name.WRITE), "deltalake-table-create");
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static void preparePartitionedTable(Configuration conf) {
        Schema schema = SchemaBuilder.record("MyRecord").fields().requiredInt("id").requiredString("name")
                .requiredString("date").requiredString("hour").endRecord();
        try {
            List<GenericData.Record> fileFirstSnapshotRecords = List.of(new GenericData.Record(schema),
                    new GenericData.Record(schema), new GenericData.Record(schema));
            List<GenericData.Record> fileSecondSnapshotRecords =
                    List.of(new GenericData.Record(schema), new GenericData.Record(schema));
            List<GenericData.Record> fileThirdSnapshotRecords =
                    List.of(new GenericData.Record(schema), new GenericData.Record(schema));
            List<GenericData.Record> fileFourthSnapshotRecords =
                    List.of(new GenericData.Record(schema), new GenericData.Record(schema));

            fileFirstSnapshotRecords.get(0).put("id", 0);
            fileFirstSnapshotRecords.get(0).put("name", "Order 1");
            fileFirstSnapshotRecords.get(0).put("date", "01-01-2025");
            fileFirstSnapshotRecords.get(0).put("hour", 10);

            fileFirstSnapshotRecords.get(1).put("id", 1);
            fileFirstSnapshotRecords.get(1).put("name", "Order 2");
            fileFirstSnapshotRecords.get(1).put("date", "01-01-2025");
            fileFirstSnapshotRecords.get(1).put("hour", 10);

            fileFirstSnapshotRecords.get(2).put("id", 2);
            fileFirstSnapshotRecords.get(2).put("name", "Order 3");
            fileFirstSnapshotRecords.get(2).put("date", "01-01-2025");
            fileFirstSnapshotRecords.get(2).put("hour", 10);

            fileSecondSnapshotRecords.get(0).put("id", 3);
            fileSecondSnapshotRecords.get(0).put("name", "Order 10");
            fileSecondSnapshotRecords.get(0).put("date", "01-01-2025");
            fileSecondSnapshotRecords.get(0).put("hour", 15);

            fileSecondSnapshotRecords.get(1).put("id", 4);
            fileSecondSnapshotRecords.get(1).put("name", "Order 11");
            fileSecondSnapshotRecords.get(1).put("date", "01-01-2025");
            fileSecondSnapshotRecords.get(1).put("hour", 15);

            fileThirdSnapshotRecords.get(0).put("id", 5);
            fileThirdSnapshotRecords.get(0).put("name", "Order 21");
            fileThirdSnapshotRecords.get(0).put("date", "01-02-2025");
            fileThirdSnapshotRecords.get(0).put("hour", 12);

            fileThirdSnapshotRecords.get(1).put("id", 6);
            fileThirdSnapshotRecords.get(1).put("name", "Order 22");
            fileThirdSnapshotRecords.get(1).put("date", "01-02-2025");
            fileThirdSnapshotRecords.get(1).put("hour", 12);

            fileFourthSnapshotRecords.get(0).put("id", 7);
            fileFourthSnapshotRecords.get(0).put("name", "Order 30");
            fileFourthSnapshotRecords.get(0).put("date", "01-02-2025");
            fileFourthSnapshotRecords.get(0).put("hour", 16);

            fileFourthSnapshotRecords.get(1).put("id", 8);
            fileFourthSnapshotRecords.get(1).put("name", "Order 31");
            fileFourthSnapshotRecords.get(1).put("date", "01-02-2025");
            fileFourthSnapshotRecords.get(1).put("hour", 16);

            Path path = new Path(DELTA_PARTITIONED_TABLE, "firstFile.parquet");
            ParquetWriter<GenericData.Record> writer =
                    AvroParquetWriter.<GenericData.Record> builder(path).withConf(conf).withSchema(schema).build();
            for (GenericData.Record record : fileFirstSnapshotRecords) {
                writer.write(record);
            }
            FileSystem fs = FileSystem.getLocal(conf);
            writer.close();
            long size = fs.getFileStatus(path).getLen();

            Path path2 = new Path(DELTA_PARTITIONED_TABLE, "secondFile.parquet");
            ParquetWriter<GenericData.Record> writer2 =
                    AvroParquetWriter.<GenericData.Record> builder(path2).withConf(conf).withSchema(schema).build();
            for (GenericData.Record record : fileSecondSnapshotRecords) {
                writer2.write(record);
            }
            writer2.close();
            long size2 = fs.getFileStatus(path2).getLen();

            Path path3 = new Path(DELTA_PARTITIONED_TABLE, "thirdFile.parquet");
            ParquetWriter<GenericData.Record> writer3 =
                    AvroParquetWriter.<GenericData.Record> builder(path3).withConf(conf).withSchema(schema).build();
            for (GenericData.Record record : fileThirdSnapshotRecords) {
                writer3.write(record);
            }
            writer3.close();
            long size3 = fs.getFileStatus(path3).getLen();

            Path path4 = new Path(DELTA_PARTITIONED_TABLE, "fourthFile.parquet");
            ParquetWriter<GenericData.Record> writer4 =
                    AvroParquetWriter.<GenericData.Record> builder(path4).withConf(conf).withSchema(schema).build();
            for (GenericData.Record record : fileFourthSnapshotRecords) {
                writer4.write(record);
            }
            writer4.close();
            long size4 = fs.getFileStatus(path4).getLen();

            DeltaLog log = DeltaLog.forTable(conf, DELTA_PARTITIONED_TABLE);
            OptimisticTransaction txn = log.startTransaction();
            Metadata metaData = txn.metadata().copyBuilder().partitionColumns(Arrays.asList("date", "hour"))
                    .schema(new StructType().add(new StructField("id", new IntegerType(), true))
                            .add(new StructField("name", new StringType(), true))
                            .add(new StructField("date", new StringType(), true))
                            .add(new StructField("hour", new IntegerType(), true)))
                    .build();

            Map<String, String> partitionValues = new HashMap<>();
            partitionValues.put("date", "01-01-2025");
            partitionValues.put("hour", "10");
            List<Action> actions = List.of(new AddFile("firstFile.parquet", partitionValues, size,
                    System.currentTimeMillis(), true, null, null));
            txn.updateMetadata(metaData);
            txn.commit(actions, new Operation(Operation.Name.CREATE_TABLE), "deltalake-table-create");

            txn = log.startTransaction();
            partitionValues.clear();
            partitionValues.put("date", "01-01-2025");
            partitionValues.put("hour", "15");
            actions = List.of(new AddFile("secondFile.parquet", partitionValues, size2, System.currentTimeMillis(),
                    true, null, null));
            txn.commit(actions, new Operation(Operation.Name.WRITE), "deltalake-table-create");

            txn = log.startTransaction();
            partitionValues.clear();
            partitionValues.put("date", "01-02-2025");
            partitionValues.put("hour", "12");
            actions = List.of(new AddFile("thirdFile.parquet", partitionValues, size3, System.currentTimeMillis(), true,
                    null, null));
            txn.commit(actions, new Operation(Operation.Name.WRITE), "deltalake-table-create");

            txn = log.startTransaction();
            partitionValues.clear();
            partitionValues.put("date", "01-02-2025");
            partitionValues.put("hour", "16");
            actions = List.of(new AddFile("fourthFile.parquet", partitionValues, size4, System.currentTimeMillis(),
                    true, null, null));
            txn.commit(actions, new Operation(Operation.Name.WRITE), "deltalake-table-create");

        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static void prepareTimestampPartitionedTable(Configuration conf) {
        Schema schema = SchemaBuilder.record("MyRecord").fields().requiredInt("id").requiredString("name")
                .requiredString("timestamp").endRecord();
        try {
            List<GenericData.Record> fileFirstSnapshotRecords = List.of(new GenericData.Record(schema),
                    new GenericData.Record(schema), new GenericData.Record(schema));
            List<GenericData.Record> fileSecondSnapshotRecords =
                    List.of(new GenericData.Record(schema), new GenericData.Record(schema));
            List<GenericData.Record> fileThirdSnapshotRecords =
                    List.of(new GenericData.Record(schema), new GenericData.Record(schema));
            List<GenericData.Record> fileFourthSnapshotRecords =
                    List.of(new GenericData.Record(schema), new GenericData.Record(schema));

            fileFirstSnapshotRecords.get(0).put("id", 0);
            fileFirstSnapshotRecords.get(0).put("name", "Order 1");
            fileFirstSnapshotRecords.get(0).put("timestamp", "2025-01-01 00:01:20");

            fileFirstSnapshotRecords.get(1).put("id", 1);
            fileFirstSnapshotRecords.get(1).put("name", "Order 2");
            fileFirstSnapshotRecords.get(1).put("timestamp", "2025-01-01 00:01:20.00");

            fileFirstSnapshotRecords.get(2).put("id", 2);
            fileFirstSnapshotRecords.get(2).put("name", "Order 3");
            fileFirstSnapshotRecords.get(2).put("timestamp", "2025-01-01 00:01:20.000000");

            fileSecondSnapshotRecords.get(0).put("id", 3);
            fileSecondSnapshotRecords.get(0).put("name", "Order 10");
            fileSecondSnapshotRecords.get(0).put("timestamp", "2025-01-01T00:01:30Z");

            fileSecondSnapshotRecords.get(1).put("id", 4);
            fileSecondSnapshotRecords.get(1).put("name", "Order 11");
            fileSecondSnapshotRecords.get(1).put("timestamp", "2025-01-01T00T01:30.000000Z");

            fileThirdSnapshotRecords.get(0).put("id", 5);
            fileThirdSnapshotRecords.get(0).put("name", "Order 21");
            fileThirdSnapshotRecords.get(0).put("timestamp", "2025-01-02 00:02:20.100");

            fileThirdSnapshotRecords.get(1).put("id", 6);
            fileThirdSnapshotRecords.get(1).put("name", "Order 22");
            fileThirdSnapshotRecords.get(1).put("timestamp", "2025-01-02 00:02:20.100");

            fileFourthSnapshotRecords.get(0).put("id", 7);
            fileFourthSnapshotRecords.get(0).put("name", "Order 30");
            fileFourthSnapshotRecords.get(0).put("timestamp", "2025-01-02T00:02:30.100000Z");

            fileFourthSnapshotRecords.get(1).put("id", 8);
            fileFourthSnapshotRecords.get(1).put("name", "Order 31");
            fileFourthSnapshotRecords.get(1).put("timestamp", "2025-01-02T00:02:30.100000Z");

            Path path = new Path(DELTA_TIMESTAMP_PARTITIONED_TABLE, "firstFile.parquet");
            ParquetWriter<GenericData.Record> writer =
                    AvroParquetWriter.<GenericData.Record> builder(path).withConf(conf).withSchema(schema).build();
            for (GenericData.Record record : fileFirstSnapshotRecords) {
                writer.write(record);
            }
            FileSystem fs = FileSystem.getLocal(conf);
            writer.close();
            long size = fs.getFileStatus(path).getLen();

            Path path2 = new Path(DELTA_TIMESTAMP_PARTITIONED_TABLE, "secondFile.parquet");
            ParquetWriter<GenericData.Record> writer2 =
                    AvroParquetWriter.<GenericData.Record> builder(path2).withConf(conf).withSchema(schema).build();
            for (GenericData.Record record : fileSecondSnapshotRecords) {
                writer2.write(record);
            }
            writer2.close();
            long size2 = fs.getFileStatus(path2).getLen();

            Path path3 = new Path(DELTA_TIMESTAMP_PARTITIONED_TABLE, "thirdFile.parquet");
            ParquetWriter<GenericData.Record> writer3 =
                    AvroParquetWriter.<GenericData.Record> builder(path3).withConf(conf).withSchema(schema).build();
            for (GenericData.Record record : fileThirdSnapshotRecords) {
                writer3.write(record);
            }
            writer3.close();
            long size3 = fs.getFileStatus(path3).getLen();

            Path path4 = new Path(DELTA_TIMESTAMP_PARTITIONED_TABLE, "fourthFile.parquet");
            ParquetWriter<GenericData.Record> writer4 =
                    AvroParquetWriter.<GenericData.Record> builder(path4).withConf(conf).withSchema(schema).build();
            for (GenericData.Record record : fileFourthSnapshotRecords) {
                writer4.write(record);
            }
            writer4.close();
            long size4 = fs.getFileStatus(path4).getLen();

            DeltaLog log = DeltaLog.forTable(conf, DELTA_TIMESTAMP_PARTITIONED_TABLE);
            OptimisticTransaction txn = log.startTransaction();
            Metadata metaData = txn.metadata().copyBuilder().partitionColumns(Arrays.asList("timestamp"))
                    .schema(new StructType().add(new StructField("id", new IntegerType(), true))
                            .add(new StructField("name", new StringType(), true))
                            .add(new StructField("timestamp", new TimestampType(), true)))
                    .build();

            Map<String, String> partitionValues = new HashMap<>();
            partitionValues.put("timestamp", "2025-01-01 00:01:20");
            List<Action> actions = List.of(new AddFile("firstFile.parquet", partitionValues, size,
                    System.currentTimeMillis(), true, null, null));
            txn.updateMetadata(metaData);
            txn.commit(actions, new Operation(Operation.Name.CREATE_TABLE), "deltalake-table-create");

            txn = log.startTransaction();
            partitionValues.clear();
            partitionValues.put("timestamp", "2025-01-01T00:01:30Z");
            actions = List.of(new AddFile("secondFile.parquet", partitionValues, size2, System.currentTimeMillis(),
                    true, null, null));
            txn.commit(actions, new Operation(Operation.Name.WRITE), "deltalake-table-create");

            txn = log.startTransaction();
            partitionValues.clear();
            partitionValues.put("timestamp", "2025-01-02 00:02:20.100");
            actions = List.of(new AddFile("thirdFile.parquet", partitionValues, size3, System.currentTimeMillis(), true,
                    null, null));
            txn.commit(actions, new Operation(Operation.Name.WRITE), "deltalake-table-create");

            txn = log.startTransaction();
            partitionValues.clear();
            partitionValues.put("timestamp", "2025-01-02T00:02:30.100000Z");
            actions = List.of(new AddFile("fourthFile.parquet", partitionValues, size4, System.currentTimeMillis(),
                    true, null, null));
            txn.commit(actions, new Operation(Operation.Name.WRITE), "deltalake-table-create");

        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Writes a table partitioned by a timestamp whose values have sub-millisecond parts, one row per file, indexed by
     * id - 1: the epoch, +456us, +999us, +1000us and 2026-03-15T09:00:00.123456.
     * <p>
     * The files sit at the table root and the partition values are written by hand, as in
     * {@link #prepareTimestampPartitionedTable}. Delta Kernel would put each file under a directory named after the
     * URL-encoded value, and the S3 mock answers 404 when such a key is deleted, which breaks every later test that
     * recreates the bucket.
     */
    public static void prepareSubMsPartitionedTable(Configuration conf) {
        String[] partitionValues = { "1970-01-01 00:00:00", "1970-01-01 00:00:00.000456", "1970-01-01 00:00:00.000999",
                "1970-01-01 00:00:00.001", "2026-03-15 09:00:00.123456" };
        Schema schema = SchemaBuilder.record("SubMsRecord").fields().requiredLong("id").endRecord();
        try {
            FileSystem fs = FileSystem.getLocal(conf);
            DeltaLog log = DeltaLog.forTable(conf, DELTA_SUB_MS_PARTITIONED_TABLE);
            for (int i = 0; i < partitionValues.length; i++) {
                String fileName = "part" + (i + 1) + ".parquet";
                Path path = new Path(DELTA_SUB_MS_PARTITIONED_TABLE, fileName);
                try (ParquetWriter<GenericData.Record> writer = AvroParquetWriter.<GenericData.Record> builder(path)
                        .withConf(conf).withSchema(schema).build()) {
                    GenericData.Record record = new GenericData.Record(schema);
                    record.put("id", i + 1L);
                    writer.write(record);
                }
                OptimisticTransaction txn = log.startTransaction();
                List<Action> actions = List.of(new AddFile(fileName, Map.of("ts", partitionValues[i]),
                        fs.getFileStatus(path).getLen(), System.currentTimeMillis(), true, null, null));
                if (i == 0) {
                    txn.updateMetadata(txn.metadata().copyBuilder().partitionColumns(List.of("ts"))
                            .schema(new StructType().add(new StructField("id", new LongType(), true))
                                    .add(new StructField("ts", new TimestampType(), true)))
                            .build());
                    txn.commit(actions, new Operation(Operation.Name.CREATE_TABLE), "deltalake-table-create");
                } else {
                    txn.commit(actions, new Operation(Operation.Name.WRITE), "deltalake-table-create");
                }
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
