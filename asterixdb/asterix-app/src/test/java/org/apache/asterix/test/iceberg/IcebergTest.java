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
package org.apache.asterix.test.iceberg;

import static org.apache.asterix.api.common.LocalCloudUtilAdobeMock.fillConfigTemplate;
import static org.apache.asterix.test.cloud_storage.CloudStorageTest.CONFIG_FILE;
import static org.apache.asterix.test.cloud_storage.CloudStorageTest.CONFIG_FILE_TEMPLATE;
import static org.apache.asterix.test.cloud_storage.CloudStorageTest.MOCK_SERVER_HOSTNAME_FRAGMENT;
import static org.apache.hyracks.util.file.FileUtil.joinPath;
import static org.apache.iceberg.types.Types.NestedField.required;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.asterix.api.common.LocalCloudUtilAdobeMock;
import org.apache.asterix.common.config.GlobalConfig;
import org.apache.asterix.external.awsclient.EnsureCloseAWSClientFactory;
import org.apache.asterix.external.util.aws.AwsConstants;
import org.apache.asterix.external.util.iceberg.IcebergConstants;
import org.apache.asterix.external.util.iceberg.IcebergUtils;
import org.apache.asterix.external.util.iceberg.nessie.NessieUtils;
import org.apache.asterix.test.common.TestConstants;
import org.apache.asterix.test.common.TestExecutor;
import org.apache.asterix.test.runtime.LangExecutionUtil;
import org.apache.asterix.testframework.context.TestCaseContext;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.DVFileWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.nessie.NessieCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.iceberg.parquet.VariantShreddingFunction;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.MethodSorters;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import com.adobe.testing.s3mock.testcontainers.S3MockContainer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;

/**
 * Runs an AWS S3 mock server and test for iceberg catalogs and tables
 */
@RunWith(Parameterized.class)
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class IcebergTest {
    private static final Logger LOGGER = LogManager.getLogger();
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String SUITE_TESTS = "testsuite_iceberg.xml";
    private static final String ONLY_TESTS = "testsuite_iceberg_only.xml";

    // s3 config
    private static final String MOCK_SERVER_REGION = "us-west-2";
    private static final String ICEBERG_CONTAINER = "iceberg-container";
    private static final String ALL_ICEBERG_TYPES_PATH = joinPath("data", "json", "iceberg_all_types.json");
    private static S3MockContainer s3Mock;

    // Nessie config
    private static GenericContainer<?> nessie;
    private static final DockerImageName NESSIE_IMAGE = DockerImageName.parse("ghcr.io/projectnessie/nessie:0.107.5");
    private static final int NESSIE_PORT = 19120;
    private static final String NESSIE_URI = "http://localhost:" + NESSIE_PORT + "/api/v2";
    private static final String NESSIE_WAREHOUSE = "s3://" + ICEBERG_CONTAINER + "/nessie/warehouse";
    private static final Namespace NAMESPACE = Namespace.of("my_namespace");
    private static final TableIdentifier TABLE_ID = TableIdentifier.of(NAMESPACE, "users");
    private static final TableIdentifier ALL_TYPES_TABLE_ID = TableIdentifier.of(NAMESPACE, "allTypes");
    private static final TableIdentifier ALL_TYPES_VARIANT_TABLE_ID = TableIdentifier.of(NAMESPACE, "allTypesVariant");
    private static final TableIdentifier DEPTH_TEST_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "depthTestVariant");
    private static final TableIdentifier MAX_DEPTH_VARIANT_TABLE_ID = TableIdentifier.of(NAMESPACE, "maxDepthVariant");
    private static final TableIdentifier SHREDDED_VARIANT_TABLE_ID = TableIdentifier.of(NAMESPACE, "shreddedVariant");
    private static final TableIdentifier TEMPORAL_PRECISION_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "temporalPrecision");
    private static final TableIdentifier TEMPORAL_EQ_DELETE_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "temporalEqDelete");
    private static final TableIdentifier TEMPORAL_ZONE_TABLE_ID = TableIdentifier.of(NAMESPACE, "temporalZone");
    private static final TableIdentifier NUMERIC_PRECISION_TABLE_ID = TableIdentifier.of(NAMESPACE, "numericPrecision");
    private static final TableIdentifier NO_SCHEMA_ID_TABLE_ID = TableIdentifier.of(NAMESPACE, "noSchemaId");
    private static final TableIdentifier MANY_FILES_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "manyFilesVariant");
    private static final TableIdentifier DOTTED_FIELD_NAME_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "dottedFieldNameVariant");
    private static final TableIdentifier MIXED_SHREDDING_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "mixedShreddingVariant");
    private static final TableIdentifier FLOAT_NAN_VARIANT_TABLE_ID = TableIdentifier.of(NAMESPACE, "floatNanVariant");
    private static final TableIdentifier MISSING_FIELD_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "missingFieldVariant");
    private static final TableIdentifier TEMPORAL_VARIANT_TABLE_ID = TableIdentifier.of(NAMESPACE, "temporalVariant");
    private static final TableIdentifier STALE_BOUNDS_TEMPORAL_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "temporalVariantStaleBounds");
    private static final TableIdentifier REQUESTED_FIELDS_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "requestedFieldsVariant");
    private static final TableIdentifier REQUESTED_FIELDS_DECIMAL_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "requestedFieldsDecimal");
    /** Files whose variant is fully shredded; the rest shred only "name", so their "bucket" has no bounds. */
    private static final int MIXED_SHREDDING_SHREDDED_FILES = 3;
    private static final int MIXED_SHREDDING_FILE_COUNT = 6;
    // One shredded single-row data file per bucket value (0..N-1). The variant-stats-pushdown query suite only
    // Do not change this without re-checking the suites that depend on it. variant-predicate-shapes filters on
    // "bucket < 98" and expects the last two buckets, so it needs at least 100; the flag-off step of
    // variant-stats-pushdown asserts processedObjects equals the whole file count, so it needs exactly this number.
    private static final int MANY_FILES_VARIANT_FILE_COUNT = 100;
    private static final TableIdentifier DELETES_VARIANT_TABLE_ID = TableIdentifier.of(NAMESPACE, "deletesVariant");
    // Same per-bucket shredded layout as manyFilesVariant, but with equality deletes. The variant-deletes query suite
    // only references buckets 0..5, so any count >= 6 keeps its expected results valid; kept above that so a pruned
    // scan is a visible fraction of the table.
    private static final int DELETES_VARIANT_FILE_COUNT = 20;
    /** Buckets whose (single) row is removed by an equality delete. Row id is bucket + 1. */
    private static final int[] DELETES_VARIANT_DELETED_BUCKETS = { 2, 3 };
    private static final TableIdentifier NESTED_DELETE_KEY_TABLE_ID = TableIdentifier.of(NAMESPACE, "nestedDeleteKey");
    private static final int NESTED_DELETE_KEY_ROW_COUNT = 10;
    /** Rows removed by the equality delete on s.k: ids 1..N. The one on p.d removes the last row. */
    private static final int NESTED_DELETE_KEY_DELETED_COUNT = 3;
    private static final TableIdentifier DELETION_VECTOR_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "deletionVectorVariant");
    // Single-row files for buckets 0..N-1, plus one extra file holding DELETION_VECTOR_MULTI_ROW_BUCKETS. The
    // variant-deletion-vectors suite references buckets 0..5 and the 100..102 group only, so any count >= 6 keeps its
    // expected results valid.
    private static final int DELETION_VECTOR_VARIANT_FILE_COUNT = 20;
    /** The single-row file emptied by a deletion vector. Row id is bucket + 1. */
    private static final int DELETION_VECTOR_DELETED_BUCKET = 3;
    /**
     * Buckets sharing one data file, so a deletion vector can remove only the middle row (bucket 101, at position 1)
     * and leave the other two. Far from the single-row range so a predicate selects one group or the other.
     */
    private static final int[] DELETION_VECTOR_MULTI_ROW_BUCKETS = { 100, 101, 102 };
    /**
     * A second multi-row file whose deletion vector removes MORE THAN ONE position. Every other DV in this fixture
     * deletes a single position, so without this the multi-position encoding of the roaring bitmap is never exercised.
     * Buckets sit in a range no other step in the suite selects, so this file changes no existing expectation.
     */
    private static final int[] DELETION_VECTOR_MULTI_DELETE_BUCKETS = { 50, 51, 52, 53 };
    private static final TableIdentifier NESTED_KEY_COLLISIONS_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "nestedKeyCollisions");
    private static final TableIdentifier MANY_ROW_GROUPS_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "manyRowGroupsVariant");
    /**
     * One data file holding every row, deliberately written with a tiny Parquet row-group size so it contains many
     * row groups. Every other fixture file has a single row group, so this is the only thing that makes the reader's
     * row-group loop iterate. The row count and row-group size are paired: the fixture asserts more than one row
     * group was actually produced, so the test cannot silently degrade into the single-row-group case.
     */
    private static final int MANY_ROW_GROUPS_VARIANT_ROW_COUNT = 5000;
    private static final int MANY_ROW_GROUPS_ROW_GROUP_BYTES = 16384;
    private static final TableIdentifier NESTED_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "nestedVariantInStruct");
    private static final int NESTED_VARIANT_ROW_COUNT = 4;
    private static final TableIdentifier PARTITIONED_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "partitionedVariant");
    /** Buckets 0..N-1, one row per file, grouped into partitions of PARTITIONED_VARIANT_GROUP_SIZE consecutive buckets. */
    private static final int PARTITIONED_VARIANT_FILE_COUNT = 12;
    private static final int PARTITIONED_VARIANT_GROUP_SIZE = 3;
    private static final TableIdentifier TWO_VARIANTS_TABLE_ID = TableIdentifier.of(NAMESPACE, "twoVariants");
    private static final int TWO_VARIANTS_FILE_COUNT = 6;
    private static final TableIdentifier RENAMED_VARIANT_TABLE_ID = TableIdentifier.of(NAMESPACE, "renamedVariant");
    private static final TableIdentifier PARTIALLY_SHREDDED_VARIANT_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "partiallyShreddedVariant");
    private static final TableIdentifier TEMPORAL_AS_NUMBER_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "temporalAsNumber");
    private static final TableIdentifier TEMPORAL_AS_NUMBER_ROW_GROUPS_TABLE_ID =
            TableIdentifier.of(NAMESPACE, "temporalAsNumberRowGroups");
    /** Rows of temporalAsNumberRowGroups: row i holds time i * 21.6 s, so the day is spread over every row group. */
    private static final int TEMPORAL_AS_NUMBER_ROW_GROUP_ROWS = 4000;

    protected TestCaseContext tcCtx;

    public IcebergTest(TestCaseContext tcCtx) {
        this.tcCtx = tcCtx;
    }

    @BeforeClass
    public static void setUp() throws Exception {
        assertFlagsOffExpectationsAreCopies();
        final TestExecutor testExecutor = new TestExecutor();
        LOGGER.info("Starting S3 mock and Nessie containers");
        s3Mock = LocalCloudUtilAdobeMock.startS3CloudEnvironment(true);
        nessie = new GenericContainer<>(NESSIE_IMAGE).withExposedPorts(NESSIE_PORT);
        nessie.setPortBindings(List.of(NESSIE_PORT + ":" + NESSIE_PORT));
        nessie.start();
        testExecutor.setNessieEndpointDefault(NESSIE_URI);

        prepareIcebergContainer();
        prepareIcebergData();

        testExecutor.executorId = "cloud";
        testExecutor.stripSubstring = "//DB:";
        fillConfigTemplate(MOCK_SERVER_HOSTNAME_FRAGMENT + s3Mock.getHttpServerPort(), CONFIG_FILE_TEMPLATE,
                CONFIG_FILE);
        System.setProperty(TestConstants.S3_SERVICE_ENDPOINT_KEY,
                MOCK_SERVER_HOSTNAME_FRAGMENT + s3Mock.getHttpServerPort());
        LangExecutionUtil.setUp(CONFIG_FILE, testExecutor);
        System.setProperty(GlobalConfig.CONFIG_FILE_PROPERTY, CONFIG_FILE);
    }

    /**
     * The variant-flags-off suite runs variant-shredded's queries with both pushdown flags disabled, and shows the
     * optimized and unoptimized reads agree by reusing variant-shredded's expected files verbatim. Nothing in the test
     * framework ties the two copies together, so regenerating them independently would leave a suite that still passes
     * but no longer compares the two reads - only each read against itself. Checked here rather than as a test case
     * because it is a property of the fixtures, and failing before the containers start makes the cause obvious.
     */
    private static void assertFlagsOffExpectationsAreCopies() throws IOException {
        Path results = Paths.get("src", "test", "resources", "runtimets", "results", "iceberg");
        for (String fileName : List.of("result.020.adm", "result.030.adm")) {
            Path optimized = results.resolve("variant-shredded").resolve(fileName);
            Path flagsOff = results.resolve("variant-flags-off").resolve(fileName);
            Assert.assertArrayEquals(
                    fileName + ": variant-flags-off's expected file must stay byte-identical to "
                            + "variant-shredded's - the suite proves the two reads agree only for as long as it reuses the "
                            + "same expectation. If variant-shredded's output changed legitimately, copy it across rather "
                            + "than regenerating the two independently.",
                    Files.readAllBytes(optimized), Files.readAllBytes(flagsOff));
        }
    }

    @Parameters(name = "IcebergTest {index}: {0}")
    public static Collection<Object[]> tests() throws Exception {
        return LangExecutionUtil.tests(ONLY_TESTS, SUITE_TESTS);
    }

    @Test
    public void test() throws Exception {
        LangExecutionUtil.test(tcCtx);
    }

    private static void prepareIcebergContainer() {
        S3ClientBuilder builder = S3Client.builder();
        URI endpoint = URI.create(MOCK_SERVER_HOSTNAME_FRAGMENT + s3Mock.getHttpServerPort()); // endpoint pointing to S3 mock server
        LOGGER.info("Creating bucket {} via mock endpoint {}", ICEBERG_CONTAINER, endpoint);
        builder.region(Region.of(MOCK_SERVER_REGION)).credentialsProvider(AnonymousCredentialsProvider.create())
                .endpointOverride(endpoint);
        S3Client client = builder.build();
        client.createBucket(CreateBucketRequest.builder().bucket(ICEBERG_CONTAINER).build());
        LOGGER.info("Created bucket {}", ICEBERG_CONTAINER);
        client.close();
    }

    private static void prepareIcebergData() throws Exception {
        LOGGER.info("[START] IcebergTest running…");
        try (org.apache.iceberg.nessie.NessieCatalog catalog = createNessieCatalog()) {
            ensureNamespace(catalog, NAMESPACE);
            writeUserTable(catalog);
            writeAllTypesTable(catalog);
            writeAllTypesVariantTable(catalog);
            writeDepthTestVariantTable(catalog);
            writeMaxDepthVariantTable(catalog);
            writeShreddedVariantTable(catalog);
            writePartiallyShreddedVariantTable(catalog);
            writeManyFilesVariantTable(catalog);
            writeDeletesVariantTable(catalog);
            writeNestedDeleteKeyTable(catalog);
            writeDeletionVectorVariantTable(catalog);
            writeManyRowGroupsVariantTable(catalog);
            writeTemporalPrecisionTable(catalog);
            writeNestedKeyCollisionsTable(catalog);
            writeTemporalEqDeleteTable(catalog);
            writeTemporalZoneTable(catalog);
            writeTemporalAsNumberTable(catalog);
            writeTemporalAsNumberRowGroupsTable(catalog);
            writeNumericPrecisionTable(catalog);
            writeNoSchemaIdTable(catalog);
            writeNestedVariantInStructTable(catalog);
            writePartitionedVariantTable(catalog);
            writeTwoVariantsTable(catalog);
            writeDottedFieldNameVariantTable(catalog);
            writeMixedShreddingVariantTable(catalog);
            writeFloatNanVariantTable(catalog);
            writeMissingFieldVariantTable(catalog);
            writeRenamedVariantTable(catalog);
            writeTemporalVariantTable(catalog);
            writeStaleBoundsTemporalVariantTable(catalog);
            writeRequestedFieldsVariantTable(catalog);
            writeRequestedFieldsDecimalTable(catalog);
            writeRequestedFieldsEvolvedTable(catalog);
        }
    }

    private static void writeUserTable(org.apache.iceberg.nessie.NessieCatalog catalog) throws Exception {
        Schema schemaV1 = buildSchemaV1();
        PartitionSpec spec = buildPartitionSpec(schemaV1);
        Table table = createTable(catalog, TABLE_ID, schemaV1, spec);

        LOGGER.info("[TABLE] name={}", table.name());
        LOGGER.info("[TABLE] location={}", table.location());
        LOGGER.info("[TABLE] spec={}", table.spec());
        LOGGER.info("[TABLE] schema(v1)={}", table.schema());
        GenericRecord templateV1 = GenericRecord.create(table.schema());

        long snap1 = writeSnapshot(table, templateV1, 1, 800);
        Thread.sleep(TimeUnit.SECONDS.toMillis(3));
        TestConstants.Iceberg.snapshot1SnapshotIdValue = snap1;
        TestConstants.Iceberg.snapshot1TimestampLongValue = System.currentTimeMillis();
        Thread.sleep(TimeUnit.SECONDS.toMillis(3));

        evolveSchemaAddColumn(table);
        LOGGER.info("[SCHEMA EVOLUTION] schema(now)={}", table.schema());
        GenericRecord templateV2 = GenericRecord.create(table.schema());
        long snap2 = writeSnapshot(table, templateV2, 801, 1000);
        Thread.sleep(TimeUnit.SECONDS.toMillis(3));
        // LocalDateTime.toString() drops ":ss" when the seconds are zero, which datetime() cannot parse
        TestConstants.Iceberg.snapshot2TimestampDatetimeValue =
                LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss"));
        Thread.sleep(TimeUnit.SECONDS.toMillis(3));

        LOGGER.info("[DELETE] Committing equality deletes for ids=[10, 20, 30]");
        int[] idsToDelete = { 10, 20, 30 };
        RowDelta delta = table.newRowDelta();
        for (int idToDelete : idsToDelete) {
            String country = countryForId(idToDelete);
            LOGGER.info("[DELETE] Writing equality delete for id={} (partition country={})", idToDelete, country);
            DeleteFile deleteFile = writePartitionedEqualityDelete(table, templateV2, idToDelete, country);
            delta.addDeletes(deleteFile);
        }
        delta.commit();

        long snap3 = table.currentSnapshot().snapshotId();
        TestConstants.Iceberg.snapshot3TimestampDateValue = LocalDate.now(ZoneOffset.UTC).plusDays(1).toString();
        LOGGER.info("[DELETE] Committed RowDelta snapshotId={} snapshotTimestamp={}", snap3,
                table.currentSnapshot().timestampMillis());
        printSnapshotSummary(table);
        validateCountsWithIceberg(table);
        LOGGER.info("[FINISH] snapshots: snap1={}, snap2={}, snap3={}", snap1, snap2, snap3);
    }

    private static void writeAllTypesTable(NessieCatalog catalog) throws Exception {
        Table allTypesTable =
                createTable(catalog, ALL_TYPES_TABLE_ID, buildAllTypesSchema(), PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={}", allTypesTable.name());
        LOGGER.info("[TABLE] location={}", allTypesTable.location());
        LOGGER.info("[TABLE] spec={}", allTypesTable.spec());
        LOGGER.info("[TABLE] schema(all_types)={}", allTypesTable.schema());
        writeAllTypesData(allTypesTable);
    }

    private static void writeAllTypesVariantTable(org.apache.iceberg.nessie.NessieCatalog catalog) throws Exception {
        Table variantTable = createTable(catalog, ALL_TYPES_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={}", variantTable.name());
        LOGGER.info("[TABLE] location={}", variantTable.location());
        LOGGER.info("[TABLE] schema(all_types_variant)={}", variantTable.schema());
        writeAllTypesVariantData(variantTable);
    }

    private static Schema buildAllTypesVariantSchema() {
        return new Schema(required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "variant_field", Types.VariantType.get()));
    }

    private static void writeAllTypesVariantData(Table table) throws Exception {
        GenericRecord template = GenericRecord.create(table.schema());
        List<Record> records = new ArrayList<>();

        Record allTypesRow = template.copy();
        allTypesRow.setField("id", 1);
        allTypesRow.setField("variant_field", buildVariantAllPhysicalTypes());
        records.add(allTypesRow);

        Record nullColumnRow = template.copy();
        nullColumnRow.setField("id", 2);
        nullColumnRow.setField("variant_field", null);
        records.add(nullColumnRow);

        Record topLevelArrayRow = template.copy();
        topLevelArrayRow.setField("id", 3);
        org.apache.iceberg.variants.ValueArray topLevelArray = Variants.array();
        topLevelArray.add(Variants.of(10));
        topLevelArray.add(Variants.of("twenty"));
        topLevelArray.add(Variants.of(true));
        topLevelArrayRow.setField("variant_field", Variant.of(Variants.emptyMetadata(), topLevelArray));
        records.add(topLevelArrayRow);

        Record topLevelStringRow = template.copy();
        topLevelStringRow.setField("id", 4);
        topLevelStringRow.setField("variant_field",
                Variant.of(Variants.emptyMetadata(), Variants.of("top level scalar string")));
        records.add(topLevelStringRow);

        Record topLevelNullValueRow = template.copy();
        topLevelNullValueRow.setField("id", 5);
        topLevelNullValueRow.setField("variant_field", Variant.of(Variants.emptyMetadata(), Variants.ofNull()));
        records.add(topLevelNullValueRow);

        int nextId = 6;
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.of(true));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.of(false));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.of((byte) 5));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.of((short) 1000));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.of(42));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.of(9223372036854775807L));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.of(3.14f));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.of(2.718281828459045d));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.of(new BigDecimal("3.14")));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.of(new BigDecimal("123456789.123")));
        nextId = addTopLevelScalarRow(template, records, nextId,
                Variants.of(new BigDecimal("123456789012345678901.123456789")));
        nextId = addTopLevelScalarRow(template, records, nextId,
                Variants.of(ByteBuffer.wrap(new byte[] { 1, 2, 3, 4, 5 })));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.ofDate(19723));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.ofTime(37230000000L));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.ofTimestamptz(1707000000000000L));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.ofIsoTimestampntz("2024-02-04T12:00:00"));
        nextId = addTopLevelScalarRow(template, records, nextId, Variants.ofTimestamptzNanos(1707000000000000000L));
        nextId = addTopLevelScalarRow(template, records, nextId,
                Variants.ofIsoTimestampntzNanos("2024-02-04T12:00:00"));
        nextId = addTopLevelScalarRow(template, records, nextId,
                Variants.ofUUID(UUID.fromString("550e8400-e29b-41d4-a716-446655440000")));
        // Longer than the 63-byte short-string encoding threshold, forcing SerializedPrimitive's STRING
        // case at read time instead of SerializedShortString.
        addTopLevelScalarRow(template, records, nextId, Variants.of("x".repeat(70)));

        String path = table.location() + "/data/all_types_variant.parquet";
        OutputFile out = table.io().newOutputFile(path);
        try (FileAppender<Record> writer =
                Parquet.write(out).schema(table.schema()).createWriterFunc(GenericParquetWriter::create).build()) {
            for (Record r : records) {
                writer.add(r);
            }
        }
        long bytes = out.toInputFile().getLength();
        LOGGER.info("[APPEND] file={} sizeBytes={} rows={}", path, bytes, records.size());
        DataFile df = DataFiles.builder(table.spec()).withPath(path).withRecordCount(records.size())
                .withFileSizeInBytes(bytes).withFormat(FileFormat.PARQUET).build();
        table.newAppend().appendFile(df).commit();
        LOGGER.info("[WRITE] all_types_variant table committed with {} record(s)", records.size());
    }

    private static int addTopLevelScalarRow(GenericRecord template, List<Record> records, int id,
            org.apache.iceberg.variants.VariantValue value) {
        Record row = template.copy();
        row.setField("id", id);
        row.setField("variant_field", Variant.of(Variants.emptyMetadata(), value));
        records.add(row);
        return id + 1;
    }

    private static Variant buildVariantAllPhysicalTypes() {
        VariantMetadata metadata = Variants.metadata("nullValue", "boolTrueValue", "boolFalseValue", "int8Value",
                "int16Value", "int32Value", "int64Value", "floatValue", "doubleValue", "decimal4Value", "decimal8Value",
                "decimal16Value", "stringValue", "binaryValue", "dateValue", "timeValue", "timestamptzValue",
                "timestampntzValue", "timestamptzNanosValue", "timestampntzNanosValue", "uuidValue", "objectValue",
                "arrayValue", "nestedString", "nestedInt", "nestedArray", "deepInt", "deepBool");

        ShreddedObject root = Variants.object(metadata);
        root.put("nullValue", Variants.ofNull());
        root.put("boolTrueValue", Variants.of(true));
        root.put("boolFalseValue", Variants.of(false));
        root.put("int8Value", Variants.of((byte) 5));
        root.put("int16Value", Variants.of((short) 1000));
        root.put("int32Value", Variants.of(42));
        root.put("int64Value", Variants.of(9223372036854775807L));
        root.put("floatValue", Variants.of(3.14f));
        root.put("doubleValue", Variants.of(2.718281828459045d));
        root.put("decimal4Value", Variants.of(new BigDecimal("3.14")));
        root.put("decimal8Value", Variants.of(new BigDecimal("123456789.123")));
        root.put("decimal16Value", Variants.of(new BigDecimal("123456789012345678901.123456789")));
        root.put("stringValue", Variants.of("hello variant"));
        root.put("binaryValue", Variants.of(ByteBuffer.wrap(new byte[] { 1, 2, 3, 4, 5 })));
        root.put("dateValue", Variants.ofDate(19723));
        root.put("timeValue", Variants.ofTime(37230000000L));
        root.put("timestamptzValue", Variants.ofTimestamptz(1707000000000000L));
        root.put("timestampntzValue", Variants.ofIsoTimestampntz("2024-02-04T12:00:00"));
        root.put("timestamptzNanosValue", Variants.ofTimestamptzNanos(1707000000000000000L));
        root.put("timestampntzNanosValue", Variants.ofIsoTimestampntzNanos("2024-02-04T12:00:00"));
        root.put("uuidValue", Variants.ofUUID(UUID.fromString("550e8400-e29b-41d4-a716-446655440000")));

        ShreddedObject nested = Variants.object(metadata);
        nested.put("nestedString", Variants.of("inner"));
        nested.put("nestedInt", Variants.of(7));
        ShreddedObject deepObjectInArray = Variants.object(metadata);
        deepObjectInArray.put("deepInt", Variants.of(99));
        org.apache.iceberg.variants.ValueArray nestedObjectArray = Variants.array();
        nestedObjectArray.add(deepObjectInArray);
        nested.put("nestedArray", nestedObjectArray);
        root.put("objectValue", nested);

        ShreddedObject deepObjectInTopArray = Variants.object(metadata);
        deepObjectInTopArray.put("deepBool", Variants.of(true));
        org.apache.iceberg.variants.ValueArray nestedArray = Variants.array();
        nestedArray.add(Variants.of(1));
        nestedArray.add(Variants.of("two"));
        nestedArray.add(Variants.of(3.0d));
        nestedArray.add(deepObjectInTopArray);
        root.put("arrayValue", nestedArray);

        return Variant.of(metadata, root);
    }

    private static void writeDepthTestVariantTable(org.apache.iceberg.nessie.NessieCatalog catalog) throws Exception {
        Table depthTestTable = createTable(catalog, DEPTH_TEST_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={}", depthTestTable.name());
        LOGGER.info("[TABLE] location={}", depthTestTable.location());
        LOGGER.info("[TABLE] schema(depth_test_variant)={}", depthTestTable.schema());
        writeDepthTestVariantData(depthTestTable);
    }

    private static void writeDepthTestVariantData(Table table) throws Exception {
        writeSingleVariantRow(table, "depth_test_variant.parquet", buildTwoLevelVariant());
    }

    // 1000 levels is both the largest variantDepth allowed and the deepest value Spark writes.
    private static final int MAX_VARIANT_NESTING = 1000;

    private static void writeMaxDepthVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, MAX_DEPTH_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={}", table.name());
        writeSingleVariantRow(table, "max_depth_variant.parquet", buildNestedObjectsVariant(MAX_VARIANT_NESTING));
    }

    // {"a":{"a":...{"a":1}...}} with the given number of objects
    private static Variant buildNestedObjectsVariant(int levels) {
        VariantMetadata metadata = Variants.metadata("a");
        VariantValue inner = Variants.of(1);
        for (int i = 0; i < levels; i++) {
            ShreddedObject object = Variants.object(metadata);
            object.put("a", inner);
            inner = object;
        }
        return Variant.of(metadata, inner);
    }

    private static void writeSingleVariantRow(Table table, String fileName, Variant variant) throws Exception {
        GenericRecord template = GenericRecord.create(table.schema());
        Record row = template.copy();
        row.setField("id", 1);
        row.setField("variant_field", variant);

        String path = table.location() + "/data/" + fileName;
        OutputFile out = table.io().newOutputFile(path);
        try (FileAppender<Record> writer =
                Parquet.write(out).schema(table.schema()).createWriterFunc(GenericParquetWriter::create).build()) {
            writer.add(row);
        }
        long bytes = out.toInputFile().getLength();
        LOGGER.info("[APPEND] file={} sizeBytes={} rows=1", path, bytes);
        DataFile df = DataFiles.builder(table.spec()).withPath(path).withRecordCount(1).withFileSizeInBytes(bytes)
                .withFormat(FileFormat.PARQUET).build();
        table.newAppend().appendFile(df).commit();
        LOGGER.info("[WRITE] {} committed with 1 record", table.name());
    }

    private static Variant buildTwoLevelVariant() {
        VariantMetadata metadata = Variants.metadata("a", "b");
        ShreddedObject depthTwo = Variants.object(metadata);
        depthTwo.put("b", Variants.of(42));
        ShreddedObject depthOne = Variants.object(metadata);
        depthOne.put("a", depthTwo);
        return Variant.of(metadata, depthOne);
    }

    // Top-level object fields promoted to typed_value in the PARTIALLY shredded fixture; every other field stays in
    // the object-level residual value. Deliberately a mix (scalars, a date, a nested object) so the residual carries
    // scalars, decimals, timestamps, binary, uuid, and the top-level array — the exact path Iceberg 1.10.x corrupted
    // and 1.11.0 fixed (issue #15086 / PR #15087).
    private static final Set<String> PARTIAL_SHREDDED_FIELDS =
            Set.of("int32Value", "stringValue", "boolTrueValue", "doubleValue", "dateValue", "objectValue");

    private static void writeShreddedVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, SHREDDED_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={}", table.name());
        LOGGER.info("[TABLE] location={}", table.location());
        LOGGER.info("[TABLE] schema(shredded_variant)={}", table.schema());
        // The shredding schema is derived from the all-PhysicalType object (row 1) so every supported type gets a
        // typed sub-column. The serialized file (ids 1..N) and the shredded file (ids N+1..2N) carry the SAME rows, so
        // matching them across ids proves full shredding reconstructs each value identically to serialized.
        Set<String> allFields = new TreeSet<>();
        buildVariantAllPhysicalTypes().value().asObject().fieldNames().forEach(allFields::add);
        List<Variant> rows = variantFixtureRows();
        DataFile serialized =
                writeVariantEncodingFile(table, "shredded_variant_serialized.parquet", 1, rows, null, null);
        DataFile fullyShredded = writeVariantEncodingFile(table, "shredded_variant_full.parquet", rows.size() + 1,
                variantFixtureRows(), shreddingFunc(buildVariantAllPhysicalTypes(), null), allFields);
        table.newAppend().appendFile(serialized).appendFile(fullyShredded).commit();
        LOGGER.info("[WRITE] shredded_variant table committed with {} record(s)", 2 * rows.size());
    }

    private static void writePartiallyShreddedVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, PARTIALLY_SHREDDED_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={}", table.name());
        LOGGER.info("[TABLE] location={}", table.location());
        LOGGER.info("[TABLE] schema(partially_shredded_variant)={}", table.schema());
        List<Variant> rows = variantFixtureRows();
        DataFile serialized =
                writeVariantEncodingFile(table, "partially_shredded_variant_serialized.parquet", 1, rows, null, null);
        DataFile partiallyShredded = writeVariantEncodingFile(table, "partially_shredded_variant_partial.parquet",
                rows.size() + 1, variantFixtureRows(),
                shreddingFunc(buildVariantAllPhysicalTypes(), PARTIAL_SHREDDED_FIELDS), PARTIAL_SHREDDED_FIELDS);
        table.newAppend().appendFile(serialized).appendFile(partiallyShredded).commit();
        LOGGER.info("[WRITE] partially_shredded_variant table committed with {} record(s)", 2 * rows.size());
    }

    // The per-bucket shredded variant shape shared by manyFilesVariant and deletesVariant. Several sub-field types so
    // predicate pushdown can be exercised per type end to end (int, string, double, boolean and a nested int), not
    // just on the int bucket.
    private static final VariantMetadata BUCKET_VARIANT_METADATA =
            Variants.metadata("bucket", "name", "ratio", "flag", "obj", "deep");

    /** The variant for bucket {@code i}: bucket=i, name="f"+i, ratio=i*1.5, flag=(i%2==0), obj.deep=i. */
    private static Variant bucketVariant(int i) {
        ShreddedObject nested = Variants.object(BUCKET_VARIANT_METADATA);
        nested.put("deep", Variants.of(i));
        ShreddedObject obj = Variants.object(BUCKET_VARIANT_METADATA);
        obj.put("bucket", Variants.of(i));
        obj.put("name", Variants.of("f" + i));
        obj.put("ratio", Variants.of(i * 1.5d));
        obj.put("flag", Variants.of(i % 2 == 0));
        obj.put("obj", nested);
        return Variant.of(BUCKET_VARIANT_METADATA, obj);
    }

    /**
     * Writes one fully-shredded data file holding the given {@code buckets}, one row each in the order given, and
     * stages it on {@code append} with real metrics attached, so the file's manifest entry carries a narrow bound per
     * shredded sub-field. Fixtures pass a single bucket so file-level pruning is observable: the number of objects
     * processed equals the number of data files a predicate could not skip. Several buckets in one file is for tests
     * that need a delete to remove some rows of a file without emptying it.
     *
     * @return the data file's path, so a deletion vector can reference it
     */
    private static String appendShreddedBucketFile(Table table, AppendFiles append, VariantShreddingFunction shredder,
            GenericRecord template, String filePrefix, int... buckets) throws Exception {
        String path = table.location() + "/data/" + filePrefix + buckets[0] + ".parquet";
        OutputFile out = table.io().newOutputFile(path);
        try (FileAppender<Record> writer = Parquet.write(out).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).variantShreddingFunc(shredder).build()) {
            for (int bucket : buckets) {
                Record row = template.copy();
                row.setField("id", bucket + 1);
                row.setField("variant_field", bucketVariant(bucket));
                writer.add(row);
            }
        }
        long bytes = out.toInputFile().getLength();
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        append.appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(bytes).withMetrics(metrics).build());
        return path;
    }

    /**
     * One file whose manifest bounds were taken from a file holding 2026-01-01T03:00Z while the file itself holds
     * 2026-06-01T15:00Z. A correct prune is invisible in a correct result, so these bounds make it visible: a read that
     * prunes on them drops the row, and one that does not keeps it. That shows whether an option switched temporal
     * pruning off.
     */
    private static void writeStaleBoundsTemporalVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, STALE_BOUNDS_TEMPORAL_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        VariantMetadata meta = Variants.metadata("ts", "tn", "tzn", "tnn", "d", "tm");
        long boundsInstant = 1767236400000000L;
        long actualInstant = 1780326000000000L;
        VariantShreddingFunction shredder = shreddingFunc(temporalVariant(meta, boundsInstant, 0), null);
        Set<String> fields = Set.of("ts", "tn", "tzn", "tnn", "d", "tm");
        DataFile boundsFrom = writeVariantEncodingFile(table, "stale_bounds_source.parquet", 1,
                List.of(temporalVariant(meta, boundsInstant, 0)), shredder, fields);
        DataFile actual = writeVariantEncodingFile(table, "stale_bounds_actual.parquet", 1,
                List.of(temporalVariant(meta, actualInstant, 0)), shredder, fields);
        Metrics stale = new Metrics(boundsFrom.recordCount(), boundsFrom.columnSizes(), boundsFrom.valueCounts(),
                boundsFrom.nullValueCounts(), boundsFrom.nanValueCounts(), boundsFrom.lowerBounds(),
                boundsFrom.upperBounds());
        table.newAppend()
                .appendFile(DataFiles.builder(table.spec()).withPath(actual.location()).withFormat(FileFormat.PARQUET)
                        .withFileSizeInBytes(actual.fileSizeInBytes()).withMetrics(stale).build())
                .commit();
        LOGGER.info("[WRITE] temporalVariantStaleBounds: {} carries the bounds of {}", actual.location(),
                boundsFrom.location());
    }

    /**
     * One row per file, each holding one instant as every temporal variant type: ts (TIMESTAMPTZ), tn (TIMESTAMPNTZ),
     * tzn and tnn (their nanosecond forms, a few nanoseconds off the microsecond), d (DATE) and tm (TIME). The instants
     * sit on both sides of a millisecond edge near 2026-03-15T09:00:00.123Z and of the epoch, where truncation to
     * milliseconds decides whether a row matches, so a file pruned on the wrong side of an edge loses a row.
     * <p>
     * Ids 1-15 are fully shredded single-row files with real bounds. Id 50 shares a file with id 51, whose ts is a
     * string, so Iceberg drops that file's ts bounds; id 60 is serialized and has no bounds at all.
     */
    private static void writeTemporalVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, TEMPORAL_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        VariantMetadata meta = Variants.metadata("ts", "tn", "tzn", "tnn", "d", "tm");
        long base = 1773565200123000L;
        long[] instants = { base - 1001, base - 1, base, base + 456, base + 999, base + 1000, -1999, -1500, -1000, -999,
                -500, 0, 500, 999, 1000 };
        long[] nanoOffsets = { 0, 999, -1, 1 };
        VariantShreddingFunction shredder = shreddingFunc(temporalVariant(meta, base, 0), null);
        AppendFiles append = table.newAppend();
        for (int i = 0; i < instants.length; i++) {
            List<Variant> row = List.of(temporalVariant(meta, instants[i], nanoOffsets[i % nanoOffsets.length]));
            append.appendFile(writeVariantEncodingFile(table, "temporal_" + (i + 1) + ".parquet", i + 1, row, shredder,
                    Set.of("ts", "tn", "tzn", "tnn", "d", "tm")));
        }
        ShreddedObject asString = Variants.object(meta);
        asString.put("ts", Variants.of("2026-03-15T09:00:00.123"));
        List<Variant> mixed = List.of(temporalVariant(meta, base + 456, 0), Variant.of(meta, asString));
        append.appendFile(writeVariantEncodingFile(table, "temporal_mixed.parquet", 50, mixed, shredder,
                Set.of("ts", "tn", "tzn", "tnn", "d", "tm")));
        append.appendFile(writeVariantEncodingFile(table, "temporal_serialized.parquet", 60,
                List.of(temporalVariant(meta, base + 456, 0)), null, null));
        append.commit();
        LOGGER.info("[WRITE] temporalVariant committed: {} single-row shredded files, a mixed file, a serialized one",
                instants.length);
    }

    private static Variant temporalVariant(VariantMetadata meta, long micros, long nanoOffset) {
        long microsPerDay = 86_400_000_000L;
        ShreddedObject object = Variants.object(meta);
        object.put("ts", Variants.ofTimestamptz(micros));
        object.put("tn", Variants.ofTimestampntz(micros));
        object.put("tzn", Variants.ofTimestamptzNanos(micros * 1000 + nanoOffset));
        object.put("tnn", Variants.ofTimestampntzNanos(micros * 1000 + nanoOffset));
        object.put("d", Variants.ofDate((int) Math.floorDiv(micros, microsPerDay)));
        object.put("tm", Variants.ofTime(Math.floorMod(micros, microsPerDay)));
        return Variant.of(meta, object);
    }

    /**
     * One table whose files do NOT agree on which variant sub-fields are shredded — the shape schema evolution
     * produces when a table is written over time and the shredding config changes underneath it.
     * <p>
     * The first half of the files shred every sub-field, so each carries a narrow bound for {@code bucket}. The second
     * half shred only {@code name}, so their {@code bucket} lives in the residual blob and has <b>no bound at all</b>.
     * A predicate on {@code bucket} therefore meets both kinds of file in a single scan.
     * <p>
     * The risk this pins down is losing a row: bounds must never be treated as authoritative for a file that does not
     * publish them. A file with no bound for the path must be read, not skipped — while the files that DO publish
     * bounds must still prune, or the test would pass for the trivial reason that nothing prunes at all. The two
     * queries in the suite assert both halves of that.
     */
    /**
     * The same nine variant shapes written four times, once per encoding, so a query that reads only some sub-fields
     * can be checked against the whole-value read on every encoding. Ids 1-9 are serialized, 11-19 fully shredded,
     * 21-29 shred only {@code a} and {@code n}, 31-39 shred only {@code b} and {@code arr}. Rows 7 and 9 do not match
     * the shredded types (n is a string, a is an object), so those values land in the per-field residual.
     * <p>
     * {@code w} is a second variant column and {@code st.sv} a variant inside a struct, both partly requested by the
     * suite, so the parser has to find each requested variant by field id rather than assume one top-level column.
     */
    private static void writeRequestedFieldsVariantTable(NessieCatalog catalog) throws Exception {
        Schema schema = new Schema(required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "v", Types.VariantType.get()),
                Types.NestedField.optional(3, "w", Types.VariantType.get()),
                Types.NestedField.optional(4, "st",
                        Types.StructType.of(Types.NestedField.optional(5, "sv", Types.VariantType.get()),
                                Types.NestedField.optional(6, "label", Types.StringType.get()))));
        Table table = createTable(catalog, REQUESTED_FIELDS_VARIANT_TABLE_ID, schema, PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        VariantMetadata meta = Variants.metadata("a", "b", "n", "x", "y", "z", "arr", "w", "nul", "dot.ted", "sp ace",
                "naïve", "t", "d", "f", "bo", "bin", "u", "inner", "code", "score", "label");
        List<Variant> rows = requestedFieldsRows(meta);
        GroupType full = toParquetTypedValue(rows.get(0)).asGroupType();
        Type wTyped = toParquetTypedValue(requestedFieldsW(meta, 0));
        Type svTyped = toParquetTypedValue(requestedFieldsSv(meta, 0));
        Map<String, Set<String>> encodings = new java.util.LinkedHashMap<>();
        encodings.put("serialized", null);
        encodings.put("full", Set.of());
        encodings.put("an", Set.of("a", "n"));
        encodings.put("barr", Set.of("b", "arr"));
        GenericRecord template = GenericRecord.create(table.schema());
        GenericRecord structTemplate = GenericRecord.create(table.schema().findField("st").type().asStructType());
        AppendFiles append = table.newAppend();
        int base = 0;
        for (Map.Entry<String, Set<String>> encoding : encodings.entrySet()) {
            String path = table.location() + "/data/requested_fields_" + encoding.getKey() + ".parquet";
            OutputFile out = table.io().newOutputFile(path);
            Parquet.WriteBuilder builder =
                    Parquet.write(out).schema(table.schema()).createWriterFunc(GenericParquetWriter::create);
            if (encoding.getValue() != null) {
                Type vTyped = encoding.getValue().isEmpty() ? full : keepFields(full, encoding.getValue());
                builder = builder.variantShreddingFunc(
                        (fieldId, name) -> fieldId == 2 ? vTyped : fieldId == 3 ? wTyped : svTyped);
            }
            try (FileAppender<Record> writer = builder.build()) {
                for (int i = 0; i < rows.size(); i++) {
                    int id = base + i + 1;
                    Record struct = structTemplate.copy();
                    struct.setField("sv", requestedFieldsSv(meta, id));
                    struct.setField("label", "L" + id);
                    Record row = template.copy();
                    row.setField("id", id);
                    row.setField("v", rows.get(i));
                    row.setField("w", requestedFieldsW(meta, id));
                    row.setField("st", struct);
                    writer.add(row);
                }
            }
            long bytes = out.toInputFile().getLength();
            Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
            append.appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(bytes).withMetrics(metrics).build());
            base += 10;
        }
        append.commit();
        LOGGER.info("[WRITE] requestedFieldsVariant committed: {} rows in each of {}", rows.size(), encodings.keySet());
    }

    /**
     * Every row an object holding a DECIMAL beside an int, once serialized (ids 1-3) and once fully shredded (ids
     * 11-13), so whether a DECIMAL that a query does not read is converted is visible as an error, on every row.
     */
    private static void writeRequestedFieldsDecimalTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, REQUESTED_FIELDS_DECIMAL_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        VariantMetadata meta = Variants.metadata("a", "dec");
        List<Variant> rows = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            ShreddedObject object = Variants.object(meta);
            object.put("a", Variants.of(i));
            object.put("dec", Variants.of(new BigDecimal(i + ".25")));
            rows.add(Variant.of(meta, object));
        }
        AppendFiles append = table.newAppend();
        append.appendFile(
                writeVariantEncodingFile(table, "requested_fields_decimal_serialized.parquet", 1, rows, null, null));
        append.appendFile(writeVariantEncodingFile(table, "requested_fields_decimal_shredded.parquet", 11, rows,
                shreddingFunc(rows.get(0), null), Set.of("a", "dec")));
        append.commit();
        LOGGER.info("[WRITE] requestedFieldsDecimal committed: {} rows serialized and {} shredded", rows.size(),
                rows.size());
    }

    private static GroupType keepFields(GroupType typedValue, Set<String> keep) {
        org.apache.parquet.schema.Types.GroupBuilder<GroupType> builder =
                org.apache.parquet.schema.Types.buildGroup(typedValue.getRepetition());
        for (Type field : typedValue.getFields()) {
            if (keep.contains(field.getName())) {
                builder.addField(field);
            }
        }
        return builder.named(typedValue.getName());
    }

    private static List<Variant> requestedFieldsRows(VariantMetadata meta) {
        List<Variant> rows = new ArrayList<>();
        ShreddedObject y = Variants.object(meta);
        y.put("z", Variants.of("zz"));
        org.apache.iceberg.variants.ValueArray nArr = Variants.array();
        nArr.add(Variants.of(1));
        ShreddedObject wObj = Variants.object(meta);
        wObj.put("w", Variants.of(2));
        nArr.add(wObj);
        ShreddedObject n = Variants.object(meta);
        n.put("x", Variants.of(7));
        n.put("y", y);
        n.put("arr", nArr);
        org.apache.iceberg.variants.ValueArray arr = Variants.array();
        for (int w : new int[] { 10, 20 }) {
            ShreddedObject e = Variants.object(meta);
            e.put("w", Variants.of(w));
            arr.add(e);
        }
        // 1: every field
        ShreddedObject r1 = Variants.object(meta);
        r1.put("a", Variants.of(3));
        r1.put("b", Variants.of("bee"));
        r1.put("n", n);
        r1.put("arr", arr);
        r1.put("nul", Variants.ofNull());
        r1.put("dot.ted", Variants.of("dotted"));
        r1.put("sp ace", Variants.of("spaced"));
        r1.put("naïve", Variants.of("accented"));
        r1.put("t", Variants.ofTimestamptz(1_700_000_000_123_456L));
        r1.put("d", Variants.ofDate(19_000));
        r1.put("f", Variants.of(2.5d));
        r1.put("bo", Variants.of(true));
        r1.put("bin", Variants.of(ByteBuffer.wrap(new byte[] { 1, 2, 3 })));
        r1.put("u", Variants.ofUUID("f24f9b64-81fa-49d1-b74e-8c09a6e31c56"));
        rows.add(Variant.of(meta, r1));
        // 2: a and n absent, nul present
        ShreddedObject r2 = Variants.object(meta);
        r2.put("b", Variants.of("only b"));
        r2.put("nul", Variants.ofNull());
        rows.add(Variant.of(meta, r2));
        // 3-6: not an object at all
        rows.add(Variant.of(Variants.emptyMetadata(), Variants.of(42)));
        org.apache.iceberg.variants.ValueArray top = Variants.array();
        top.add(Variants.of(1));
        top.add(Variants.of("two"));
        rows.add(Variant.of(Variants.emptyMetadata(), top));
        rows.add(Variant.of(Variants.emptyMetadata(), Variants.ofNull()));
        rows.add(null);
        // 7: n is a string, a is a string, so a request for n.x reaches a scalar
        ShreddedObject r7 = Variants.object(meta);
        r7.put("a", Variants.of("str"));
        r7.put("n", Variants.of("notobj"));
        rows.add(Variant.of(meta, r7));
        // 8: n without y, an empty array
        ShreddedObject n8 = Variants.object(meta);
        n8.put("x", Variants.of(5));
        ShreddedObject r8 = Variants.object(meta);
        r8.put("a", Variants.of(0));
        r8.put("n", n8);
        r8.put("arr", Variants.array());
        rows.add(Variant.of(meta, r8));
        // 9: a is an object and b an array, against the shredded int and string
        ShreddedObject inner = Variants.object(meta);
        inner.put("inner", Variants.of(1));
        org.apache.iceberg.variants.ValueArray bArr = Variants.array();
        bArr.add(Variants.of("p"));
        bArr.add(Variants.of("q"));
        ShreddedObject r9 = Variants.object(meta);
        r9.put("a", inner);
        r9.put("b", bArr);
        rows.add(Variant.of(meta, r9));
        return rows;
    }

    private static Variant requestedFieldsW(VariantMetadata meta, int id) {
        ShreddedObject w = Variants.object(meta);
        w.put("code", Variants.of("c" + id));
        w.put("score", Variants.of(id * 2));
        return Variant.of(meta, w);
    }

    private static Variant requestedFieldsSv(VariantMetadata meta, int id) {
        ShreddedObject sv = Variants.object(meta);
        sv.put("a", Variants.of(id));
        sv.put("label", Variants.of("sv" + id));
        return Variant.of(meta, sv);
    }

    private static void writeMixedShreddingVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, MIXED_SHREDDING_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        VariantShreddingFunction full = shreddingFunc(bucketVariant(0), null);
        // Only "name" is promoted to a typed sub-column here, so "bucket" falls into the residual and gets no bounds.
        VariantShreddingFunction nameOnly = shreddingFunc(bucketVariant(0), Set.of("name"));
        GenericRecord template = GenericRecord.create(table.schema());
        AppendFiles append = table.newAppend();
        for (int i = 0; i < MIXED_SHREDDING_SHREDDED_FILES; i++) {
            appendShreddedBucketFile(table, append, full, template, "mixed_full_", i);
        }
        for (int i = MIXED_SHREDDING_SHREDDED_FILES; i < MIXED_SHREDDING_FILE_COUNT; i++) {
            appendShreddedBucketFile(table, append, nameOnly, template, "mixed_partial_", i);
        }
        append.commit();
        LOGGER.info(
                "[WRITE] mixedShreddingVariant committed: {} fully shredded files (buckets 0..{}) and {} files "
                        + "shredding only name (buckets {}..{}), so bucket has bounds in the first group only",
                MIXED_SHREDDING_SHREDDED_FILES, MIXED_SHREDDING_SHREDDED_FILES - 1,
                MIXED_SHREDDING_FILE_COUNT - MIXED_SHREDDING_SHREDDED_FILES, MIXED_SHREDDING_SHREDDED_FILES,
                MIXED_SHREDDING_FILE_COUNT - 1);
    }

    private static final VariantMetadata MISSING_FIELD_VARIANT_METADATA = Variants.metadata("a", "b", "c", "d", "tags");

    /**
     * Files that each shred a different subset of the variant's fields, so a query naming only fields that one file
     * leaves untyped must still read MISSING for them, not NULL, from that file's rows whose residual is empty:
     * <ul>
     * <li>ids 1-4, serialized: the oracle the shredded files must agree with;</li>
     * <li>ids 11-13, shred {@code a} and {@code b};</li>
     * <li>ids 21-24, shred {@code c} only;</li>
     * <li>ids 31-33, shred {@code a}, {@code c} and {@code d}.</li>
     * </ul>
     * {@code tags} is never shredded, so it lives in the top-level residual of the rows that have it. JSON nulls appear
     * for {@code b} in every encoding (serialized, typed member, residual), and a top-level variant null appears in
     * the serialized file and in a shredded one, since those must stay NULL.
     */
    private static void writeMissingFieldVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, MISSING_FIELD_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        DataFile serialized = writeVariantEncodingFile(table, "missing_field_serialized.parquet", 1,
                List.of(missingFieldVariant("a", 1, "b", "b1"), missingFieldVariant("c", 2),
                        missingFieldVariant("a", 3, "b", null),
                        Variant.of(Variants.emptyMetadata(), Variants.ofNull())),
                null, null);
        DataFile typedAB = writeVariantEncodingFile(table, "missing_field_ab.parquet", 11,
                List.of(missingFieldVariant("a", 11, "b", "b11"), missingFieldVariant("a", 12, "b", null),
                        missingFieldVariant("a", 13)),
                shreddingFunc(missingFieldVariant("a", 0, "b", ""), null), Set.of("a", "b"));
        DataFile typedC = writeVariantEncodingFile(table, "missing_field_c.parquet", 21,
                List.of(missingFieldVariant("c", 21), missingFieldVariant("c", 22, "tags", List.of("t22", "x")),
                        missingFieldVariant("c", 23, "b", null),
                        Variant.of(Variants.emptyMetadata(), Variants.ofNull())),
                shreddingFunc(missingFieldVariant("c", 0), null), Set.of("c"));
        DataFile typedACD = writeVariantEncodingFile(table, "missing_field_acd.parquet", 31,
                List.of(missingFieldVariant("a", 31, "c", 31, "d", 31), missingFieldVariant("c", 32, "d", 32),
                        missingFieldVariant("a", 33, "c", 33, "d", 33, "tags", List.of("t33", "x"))),
                shreddingFunc(missingFieldVariant("a", 0, "c", 0, "d", 0), null), Set.of("a", "c", "d"));
        table.newAppend().appendFile(serialized).appendFile(typedAB).appendFile(typedC).appendFile(typedACD).commit();
        LOGGER.info("[WRITE] missingFieldVariant committed: serialized ids 1-4, and shredded files typing a,b "
                + "(ids 11-13), c (ids 21-24) and a,c,d (ids 31-33)");
    }

    /**
     * An object variant from alternating names and values: an Integer becomes an int, a String a string, a List of
     * strings an array, and a Java null a variant null.
     */
    private static Variant missingFieldVariant(Object... namesAndValues) {
        ShreddedObject obj = Variants.object(MISSING_FIELD_VARIANT_METADATA);
        for (int i = 0; i < namesAndValues.length; i += 2) {
            Object value = namesAndValues[i + 1];
            org.apache.iceberg.variants.VariantValue variantValue;
            if (value == null) {
                variantValue = Variants.ofNull();
            } else if (value instanceof Integer) {
                variantValue = Variants.of((Integer) value);
            } else if (value instanceof String) {
                variantValue = Variants.of((String) value);
            } else {
                org.apache.iceberg.variants.ValueArray array = Variants.array();
                for (Object element : (List<?>) value) {
                    array.add(Variants.of((String) element));
                }
                variantValue = array;
            }
            obj.put((String) namesAndValues[i], variantValue);
        }
        return Variant.of(MISSING_FIELD_VARIANT_METADATA, obj);
    }

    /**
     * A variant holding <b>both</b> a sub-field literally named {@code "a.b"} and a nested {@code a} -> {@code b}, with
     * different values, in one fully-shredded single-file table.
     * <p>
     * These two are indistinguishable once a filter's reference name is built: {@code IcebergTableFilterBuilder} joins
     * the field-access path with {@code String.join(".", ..)}, so both arrive as the string
     * {@code "variant_field.a.b"}. A rewrite that reads that as nesting would prune against the WRONG sub-field's
     * bounds, and because the two values differ, doing so skips this table's only data file and returns no rows at all.
     * The suite asserts the answer, so a mis-target is a visible wrong result rather than a silent inefficiency.
     * <p>
     * Values are chosen so the two readings disagree and the wrong one prunes everything away: the literal
     * {@code "a.b"} is 5, the nested {@code a.b} is 99, so bounds for the nested path cannot contain 5.
     */
    private static void writeDottedFieldNameVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, DOTTED_FIELD_NAME_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        VariantMetadata meta = Variants.metadata("a.b", "a", "b");
        ShreddedObject nested = Variants.object(meta);
        nested.put("b", Variants.of(99));
        ShreddedObject obj = Variants.object(meta);
        obj.put("a.b", Variants.of(5));
        obj.put("a", nested);
        Variant variant = Variant.of(meta, obj);

        VariantShreddingFunction shredder = shreddingFunc(variant, null);
        GenericRecord template = GenericRecord.create(table.schema());
        String path = table.location() + "/data/dotted_field_name.parquet";
        OutputFile out = table.io().newOutputFile(path);
        try (FileAppender<Record> writer = Parquet.write(out).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).variantShreddingFunc(shredder).build()) {
            Record row = template.copy();
            row.setField("id", 1);
            row.setField("variant_field", variant);
            writer.add(row);
        }
        long bytes = out.toInputFile().getLength();
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(bytes).withMetrics(metrics).build()).commit();
        LOGGER.info("[WRITE] dottedFieldNameVariant committed: literal \"a.b\"=5, nested a.b=99");
    }

    /**
     * Two fully shredded files whose bounds the engine reads differently from a plain double comparison, so pruning on
     * them as doubles would skip a file whose row the query returns.
     * <p>
     * File 1 holds {@code f = 16777216} as a FLOAT. The engine compares a float with an integer in float precision, so
     * {@code f = 16777217} matches it, although the two differ as doubles. File 2 holds {@code d = 1.0} and
     * {@code d = NaN} as DOUBLEs. Its bounds leave NaN out, so both are 1.0, while the engine orders NaN above every
     * number, so {@code d > 5} matches the NaN row.
     */
    private static void writeFloatNanVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, FLOAT_NAN_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        VariantShreddingFunction shredder = shreddingFunc(floatNanVariant(0f, 0d), null);
        GenericRecord template = GenericRecord.create(table.schema());
        AppendFiles append = table.newAppend();
        appendShreddedRowsFile(table, append, shredder, template, "float_nan_float.parquet", 1,
                floatNanVariant(16777216f, 0d));
        appendShreddedRowsFile(table, append, shredder, template, "float_nan_nan.parquet", 2, floatNanVariant(0f, 1.0d),
                floatNanVariant(0f, Double.NaN));
        append.commit();
        LOGGER.info("[WRITE] floatNanVariant committed: f=16777216 (id 1); d=1.0 and d=NaN in one file (ids 2, 3)");
    }

    private static final VariantMetadata FLOAT_NAN_VARIANT_METADATA = Variants.metadata("f", "d");

    private static Variant floatNanVariant(float f, double d) {
        ShreddedObject obj = Variants.object(FLOAT_NAN_VARIANT_METADATA);
        obj.put("f", Variants.of(f));
        obj.put("d", Variants.of(d));
        return Variant.of(FLOAT_NAN_VARIANT_METADATA, obj);
    }

    /** One shredded data file holding {@code rows}, with ids from {@code firstId}, staged with real metrics. */
    private static void appendShreddedRowsFile(Table table, AppendFiles append, VariantShreddingFunction shredder,
            GenericRecord template, String fileName, int firstId, Variant... rows) throws Exception {
        String path = table.location() + "/data/" + fileName;
        OutputFile out = table.io().newOutputFile(path);
        try (FileAppender<Record> writer = Parquet.write(out).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).variantShreddingFunc(shredder).build()) {
            for (int i = 0; i < rows.length; i++) {
                Record row = template.copy();
                row.setField("id", firstId + i);
                row.setField("variant_field", rows[i]);
                writer.add(row);
            }
        }
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        append.appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(out.toInputFile().getLength()).withMetrics(metrics).build());
    }

    private static void writeManyFilesVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, MANY_FILES_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        // One fully-shredded typed_value schema derived from bucket 0's shape, reused for every file, so all files
        // shred the same way and each carries its own narrow bounds.
        VariantShreddingFunction shredder = shreddingFunc(bucketVariant(0), null);
        GenericRecord template = GenericRecord.create(table.schema());
        AppendFiles append = table.newAppend();
        for (int i = 0; i < MANY_FILES_VARIANT_FILE_COUNT; i++) {
            appendShreddedBucketFile(table, append, shredder, template, "many_", i);
        }
        append.commit();
        LOGGER.info("[WRITE] manyFilesVariant committed with {} single-row shredded files",
                MANY_FILES_VARIANT_FILE_COUNT);
    }

    /**
     * The same per-bucket shredded layout as {@link #writeManyFilesVariantTable}, plus <b>equality deletes</b>, so the
     * variant read path is exercised with deletes present — a combination nothing else in either harness covers.
     * <p>
     * Two things are deliberately true of this fixture:
     * <ul>
     * <li><b>Every scan task has deletes attached.</b> An equality delete applies to all data files with a lower
     * sequence number in the same partition, so committing the deletes in a later snapshot than the appends means no
     * task takes the no-deletes branch. That forces the whole table through {@code DeleteFilter.requiredSchema()} —
     * the widened-projection read path where variant sub-path <em>projection</em> pushdown is deliberately skipped, so
     * these queries prove the fallback reconstructs variant sub-fields correctly.</li>
     * <li><b>Predicate pushdown is still active.</b> File skipping happens during scan planning and does not look at
     * deletes, which is sound because deletes only ever remove rows. So a query here must both prune to the right file
     * set and drop the deleted rows.</li>
     * </ul>
     * Equality (not positional) deletes on purpose: these tables are format v3, where position deletes are superseded
     * by deletion vectors, and equality deletes are the mechanism this harness already exercises on {@code users}.
     * Deletion vectors are covered separately, by {@code writeDeletionVectorVariantTable} and the
     * {@code variant-deletion-vectors} suite: the two delete kinds differ in scope, so both are needed. An equality
     * delete is partition-scoped and attaches to every file in the partition, disabling projection pushdown across the
     * whole scan; a deletion vector is file-scoped, so pruned and fallback reads interleave within one scan.
     */
    private static void writeDeletesVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, DELETES_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        VariantShreddingFunction shredder = shreddingFunc(bucketVariant(0), null);
        GenericRecord template = GenericRecord.create(table.schema());
        AppendFiles append = table.newAppend();
        for (int i = 0; i < DELETES_VARIANT_FILE_COUNT; i++) {
            appendShreddedBucketFile(table, append, shredder, template, "del_", i);
        }
        append.commit();

        RowDelta delta = table.newRowDelta();
        for (int bucket : DELETES_VARIANT_DELETED_BUCKETS) {
            // Row ids are bucket + 1 (see appendShreddedBucketFile).
            delta.addDeletes(writeUnpartitionedEqualityDelete(table, bucket + 1));
        }
        delta.commit();
        LOGGER.info("[WRITE] deletesVariant committed with {} single-row shredded files; deleted buckets={}",
                DELETES_VARIANT_FILE_COUNT, Arrays.toString(DELETES_VARIANT_DELETED_BUCKETS));
    }

    /**
     * One file of rows (ids 1..N) with two equality deletes, each keyed on a field of a struct: {@code s.k} and
     * {@code p.d}. The latter is a DECIMAL, which fails any query that parses it, so reading it to apply the delete must
     * not hand it to the parser. The shredded variant next to them lets a query take the variant-pruned read, which
     * applies its deletes separately.
     */
    private static void writeNestedDeleteKeyTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, NESTED_DELETE_KEY_TABLE_ID,
                new Schema(
                        Types.NestedField.optional(1, "id", Types.IntegerType.get()), Types.NestedField.optional(2, "s",
                                Types.StructType.of(Types.NestedField.optional(4, "k", Types.FixedType.ofLength(16)),
                                        Types.NestedField.optional(5, "n", Types.IntegerType.get()))),
                        Types.NestedField.optional(3, "variant_field", Types.VariantType.get()),
                        Types.NestedField.optional(6, "p",
                                Types.StructType.of(Types.NestedField.optional(7, "d", Types.DecimalType.of(10, 2))))),
                PartitionSpec.unpartitioned());
        String path = table.location() + "/data/nested-delete-key.parquet";
        OutputFile out = table.io().newOutputFile(path);
        try (FileAppender<Record> writer =
                Parquet.write(out).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                        .variantShreddingFunc(shreddingFunc(bucketVariant(0), null)).build()) {
            for (int id = 1; id <= NESTED_DELETE_KEY_ROW_COUNT; id++) {
                Record row = nestedDeleteKeyRow(table.schema(), id);
                ((Record) row.getField("s")).setField("n", id * 10);
                row.setField("id", id);
                row.setField("variant_field", bucketVariant(id));
                writer.add(row);
            }
        }
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(out.toInputFile().getLength()).withMetrics(metrics).build()).commit();

        table.newRowDelta().addDeletes(writeNestedKeyDelete(table, "s.k", 1, NESTED_DELETE_KEY_DELETED_COUNT))
                .addDeletes(
                        writeNestedKeyDelete(table, "p.d", NESTED_DELETE_KEY_ROW_COUNT, NESTED_DELETE_KEY_ROW_COUNT))
                .commit();
        LOGGER.info("[WRITE] nestedDeleteKey committed: {} rows, {} deleted by s.k, 1 deleted by p.d",
                NESTED_DELETE_KEY_ROW_COUNT, NESTED_DELETE_KEY_DELETED_COUNT);
    }

    /** Deletes the rows {@code firstId..lastId} of the nested delete key table by their value of {@code key}. */
    private static DeleteFile writeNestedKeyDelete(Table table, String key, int firstId, int lastId) throws Exception {
        Schema deleteSchema = table.schema().select(key);
        OutputFile delOut = table.io().newOutputFile(table.location() + "/deletes/delete-" + key + ".parquet");
        EqualityDeleteWriter<Record> delWriter = Parquet.writeDeletes(delOut).forTable(table).rowSchema(deleteSchema)
                .withSpec(table.spec())
                .equalityFieldIds(Collections.singletonList(table.schema().findField(key).fieldId()))
                .createWriterFunc(GenericParquetWriter::create).buildEqualityWriter();
        try (delWriter) {
            for (int id = firstId; id <= lastId; id++) {
                delWriter.write(nestedDeleteKeyRow(deleteSchema, id));
            }
        }
        return delWriter.toDeleteFile();
    }

    /** A row holding the values of {@code s.k} and {@code p.d} for {@code id}, where {@code schema} has them. */
    private static Record nestedDeleteKeyRow(Schema schema, int id) {
        Record row = GenericRecord.create(schema);
        if (schema.findField("s") != null) {
            byte[] key = new byte[16];
            key[15] = (byte) id;
            Record struct = GenericRecord.create(schema.findType("s").asStructType());
            struct.setField("k", key);
            row.setField("s", struct);
        }
        if (schema.findField("p") != null) {
            Record struct = GenericRecord.create(schema.findType("p").asStructType());
            struct.setField("d", new BigDecimal(id + ".25"));
            row.setField("p", struct);
        }
        return row;
    }

    /**
     * Schema evolution around variants. Snapshot 1: {id, v} with one serialized file (ids 1, 2). Then v is renamed to
     * v_old, a new variant v is added (a new field id with the old name), and a struct st with two variants s1 and s2;
     * a second file (ids 3, 4) is written with that schema, and an equality delete removes id 2 from both files.
     */
    private static void writeRequestedFieldsEvolvedTable(NessieCatalog catalog) throws Exception {
        Schema schema = new Schema(required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "v", Types.VariantType.get()));
        Table table = createTable(catalog, TableIdentifier.of(NAMESPACE, "requestedFieldsEvolved"), schema,
                PartitionSpec.unpartitioned());
        VariantMetadata meta = Variants.metadata("a", "b", "c", "d", "z");
        List<Map<String, Object>> first = new ArrayList<>();
        first.add(Map.of("id", 1, "v", evolvedVariant(meta, 1, 10, "x", 5)));
        first.add(Map.of("id", 2, "v", evolvedVariant(meta, 2, 20, null, null)));
        table.newAppend().appendFile(writeEvolvedVariantFile(table, "ev_first.parquet", first)).commit();
        TestConstants.Iceberg.requestedFieldsEvolvedSnapshot1IdValue = table.currentSnapshot().snapshotId();

        table.updateSchema().renameColumn("v", "v_old").commit();
        table.updateSchema().addColumn("v", Types.VariantType.get())
                .addColumn("st", Types.StructType.of(Types.NestedField.optional(100, "s1", Types.VariantType.get()),
                        Types.NestedField.optional(101, "s2", Types.VariantType.get())))
                .commit();
        Types.StructType st = table.schema().findField("st").type().asStructType();
        List<Map<String, Object>> second = new ArrayList<>();
        second.add(Map.of("id", 3, "v_old", evolvedVariant(meta, 3, 30, null, null), "v",
                evolvedVariant(meta, 300, 3000, null, null), "st", evolvedStruct(st,
                        evolvedVariant(meta, 31, null, null, null), evolvedVariant(meta, 32, 33, null, null))));
        second.add(Map.of("id", 4, "v_old", evolvedVariant(meta, 4, null, null, null), "v",
                evolvedVariant(meta, 400, null, null, null), "st", evolvedStruct(st,
                        evolvedVariant(meta, null, 41, null, null), evolvedVariant(meta, 42, null, null, null))));
        table.newAppend().appendFile(writeEvolvedVariantFile(table, "ev_second.parquet", second)).commit();
        table.newRowDelta().addDeletes(writeUnpartitionedEqualityDelete(table, 2)).commit();
        LOGGER.info("[WRITE] requestedFieldsEvolved: schema {} snapshot1 {}", table.schema(),
                TestConstants.Iceberg.requestedFieldsEvolvedSnapshot1IdValue);
    }

    /** {a: a, b: {c: bc, d: bd}, z: z}, leaving out every null part. */
    private static Variant evolvedVariant(VariantMetadata meta, Integer a, Integer bc, String bd, Integer z) {
        ShreddedObject object = Variants.object(meta);
        if (a != null) {
            object.put("a", Variants.of(a));
        }
        if (bc != null || bd != null) {
            ShreddedObject b = Variants.object(meta);
            if (bc != null) {
                b.put("c", Variants.of(bc));
            }
            if (bd != null) {
                b.put("d", Variants.of(bd));
            }
            object.put("b", b);
        }
        if (z != null) {
            object.put("z", Variants.of(z));
        }
        return Variant.of(meta, object);
    }

    private static Record evolvedStruct(Types.StructType st, Variant s1, Variant s2) {
        GenericRecord record = GenericRecord.create(st);
        record.setField("s1", s1);
        record.setField("s2", s2);
        return record;
    }

    private static DataFile writeEvolvedVariantFile(Table table, String name, List<Map<String, Object>> rows)
            throws Exception {
        String path = table.location() + "/data/" + name;
        OutputFile out = table.io().newOutputFile(path);
        GenericRecord template = GenericRecord.create(table.schema());
        try (FileAppender<Record> writer =
                Parquet.write(out).schema(table.schema()).createWriterFunc(GenericParquetWriter::create).build()) {
            for (Map<String, Object> row : rows) {
                Record record = template.copy();
                row.forEach(record::setField);
                writer.add(record);
            }
        }
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        return DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(out.toInputFile().getLength()).withMetrics(metrics).build();
    }

    /**
     * Writes an equality delete on {@code id} for an unpartitioned table. The delete file's row schema is just
     * {@code id} rather than the whole table schema, so the variant column never appears in a delete file — the
     * equality comparison only needs the key.
     */
    private static DeleteFile writeUnpartitionedEqualityDelete(Table table, int idToDelete) throws Exception {
        Schema deleteRowSchema = table.schema().select("id");
        String delPath = table.location() + "/deletes/delete-eq-" + idToDelete + ".parquet";
        OutputFile delOut = table.io().newOutputFile(delPath);
        EqualityDeleteWriter<Record> delWriter = Parquet.writeDeletes(delOut).forTable(table)
                .rowSchema(deleteRowSchema).withSpec(table.spec())
                .equalityFieldIds(Collections.singletonList(table.schema().findField("id").fieldId()))
                .createWriterFunc(GenericParquetWriter::create).buildEqualityWriter();
        try (delWriter) {
            Record d = GenericRecord.create(deleteRowSchema);
            d.setField("id", idToDelete);
            delWriter.write(d);
        }
        DeleteFile deleteFile = delWriter.toDeleteFile();
        LOGGER.info("[DELETE FILE] location={} recordCount={} equalityFieldIds={}", deleteFile.location(),
                deleteFile.recordCount(), deleteFile.equalityFieldIds());
        return deleteFile;
    }

    /**
     * A shredded per-bucket variant table whose deletes are <b>deletion vectors</b> — the format-v3 replacement for
     * position delete files: a roaring bitmap of deleted row positions for a single data file, stored as a Puffin blob.
     * <p>
     * This covers what {@link #writeDeletesVariantTable} structurally cannot, because a DV is <em>file-scoped</em>
     * where an equality delete is partition-scoped:
     * <ul>
     * <li><b>One scan mixes both read paths.</b> Only files that have a DV carry deletes, so within a single query some
     * tasks take the no-deletes branch (variant projection pushdown active) while others take the delete-aware branch.
     * The equality-delete fixture puts every task on the delete branch and can never produce this mix.</li>
     * <li><b>A delete that removes only part of a file.</b> The multi-row file keeps two of its three rows, so the
     * delete-aware read must still return correctly reconstructed variant sub-fields rather than nothing. Position
     * deletes also make {@code DeleteFilter.requiredSchema()} add the synthetic {@code _pos} metadata column — a
     * widening equality deletes never trigger, and the one that would defeat the schema clipper if variant projection
     * pushdown were ever enabled on the delete path.</li>
     * </ul>
     * No production code here is delete-kind aware: the read path gates on whether a task has any deletes at all and
     * hands the rest to Iceberg, whose delete loader reads DVs itself. This fixture is what proves that.
     */
    private static void writeDeletionVectorVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, DELETION_VECTOR_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        VariantShreddingFunction shredder = shreddingFunc(bucketVariant(0), null);
        GenericRecord template = GenericRecord.create(table.schema());
        AppendFiles append = table.newAppend();
        String emptiedFile = null;
        for (int i = 0; i < DELETION_VECTOR_VARIANT_FILE_COUNT; i++) {
            String path = appendShreddedBucketFile(table, append, shredder, template, "dv_", i);
            if (i == DELETION_VECTOR_DELETED_BUCKET) {
                emptiedFile = path;
            }
        }
        String multiRowFile = appendShreddedBucketFile(table, append, shredder, template, "dv_multi_",
                DELETION_VECTOR_MULTI_ROW_BUCKETS);
        String multiDeleteFile = appendShreddedBucketFile(table, append, shredder, template, "dv_multidel_",
                DELETION_VECTOR_MULTI_DELETE_BUCKETS);
        append.commit();

        // A position is the row's index within its own data file, so the multi-row file's middle bucket is position 1.
        RowDelta delta = table.newRowDelta();
        delta.addDeletes(writeDeletionVector(table, emptiedFile, "single", 0L));
        delta.addDeletes(writeDeletionVector(table, multiRowFile, "multi", 1L));
        // Two positions in ONE vector, leaving the rows between and after them: the only step that exercises a
        // deletion vector holding more than a single position.
        delta.addDeletes(writeDeletionVector(table, multiDeleteFile, "multidel", 0L, 2L));
        delta.commit();
        LOGGER.info(
                "[WRITE] deletionVectorVariant committed: {} single-row files (bucket {} emptied by a DV) plus one "
                        + "multi-row file {} with position 1 DV-deleted",
                DELETION_VECTOR_VARIANT_FILE_COUNT, DELETION_VECTOR_DELETED_BUCKET,
                Arrays.toString(DELETION_VECTOR_MULTI_ROW_BUCKETS));
    }

    /**
     * Writes a deletion vector removing {@code positions} from {@code dataFilePath} and returns it. Iceberg writes the
     * bitmap as a Puffin blob; the writer's second constructor argument is the "load this data file's existing DV"
     * callback, and there is none here. Format v3 allows at most one DV per data file, which is asserted.
     */
    private static DeleteFile writeDeletionVector(Table table, String dataFilePath, String dvName, long... positions)
            throws Exception {
        String dvPath = table.location() + "/deletes/dv-" + dvName + ".puffin";
        DVFileWriter dvWriter = new BaseDVFileWriter(() -> table.io().newOutputFile(dvPath), path -> null);
        try (dvWriter) {
            for (long position : positions) {
                dvWriter.delete(dataFilePath, position, table.spec(), null);
            }
        }
        List<DeleteFile> written = dvWriter.result().deleteFiles();
        Assert.assertEquals("v3 allows at most one deletion vector per data file", 1, written.size());
        DeleteFile dv = written.get(0);
        LOGGER.info("[DV] location={} referencedDataFile={} recordCount={}", dv.location(), dv.referencedDataFile(),
                dv.recordCount());
        return dv;
    }

    /**
     * A single data file with many Parquet row groups, so a read actually iterates the row-group loop instead of
     * consuming one group and stopping. Every other fixture writes one row group per file, which leaves that loop —
     * and the row-group skipping decisions layered on it — untested.
     * <p>
     * Two things this makes reachable:
     * <ul>
     * <li><b>Row-group boundaries.</b> Thousands of rows spread over many groups will expose a reader that drops or
     * repeats rows when advancing between them. The queries assert aggregates over the whole file, so a single
     * duplicated or missing row changes the answer.</li>
     * <li><b>Row-group skipping.</b> A predicate on the real {@code id} column binds against the Iceberg schema and
     * reaches the metrics row-group filter, so groups outside its range are skipped rather than decoded.
     * {@code iceberg-parquet} has no extract-term support in its row-group filters, so a predicate on a shredded
     * variant sub-field ({@code bucket}, {@code name}) is skipped on by our own check of the {@code typed_value}
     * statistics instead; the suite runs those queries with that check on and off.</li>
     * </ul>
     * No deletes, so the read takes the variant-pruned path rather than the delete-aware one.
     */
    private static void writeManyRowGroupsVariantTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, MANY_ROW_GROUPS_VARIANT_TABLE_ID, buildAllTypesVariantSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        VariantShreddingFunction shredder = shreddingFunc(bucketVariant(0), null);
        GenericRecord template = GenericRecord.create(table.schema());
        String path = table.location() + "/data/many_row_groups.parquet";
        OutputFile out = table.io().newOutputFile(path);
        try (FileAppender<Record> writer =
                Parquet.write(out).schema(table.schema())
                        .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES,
                                Integer.toString(MANY_ROW_GROUPS_ROW_GROUP_BYTES))
                        .createWriterFunc(GenericParquetWriter::create).variantShreddingFunc(shredder).build()) {
            for (int i = 0; i < MANY_ROW_GROUPS_VARIANT_ROW_COUNT; i++) {
                Record row = template.copy();
                row.setField("id", i + 1);
                row.setField("variant_field", bucketVariant(i));
                writer.add(row);
            }
        }
        long bytes = out.toInputFile().getLength();
        assertMultipleRowGroups(table, path);
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(bytes).withMetrics(metrics).build()).commit();
        LOGGER.info("[WRITE] manyRowGroupsVariant committed: 1 file, {} rows", MANY_ROW_GROUPS_VARIANT_ROW_COUNT);
    }

    /**
     * Fails the fixture if the file ended up with a single row group. Without this the suite would still pass while
     * testing nothing it was written for, because a one-row-group file never enters the loop under test.
     */
    private static void assertMultipleRowGroups(Table table, String path) throws Exception {
        int rowGroups;
        try (ParquetFileReader reader = ParquetFileReader.open(parquetInput(table.io().newInputFile(path)))) {
            rowGroups = reader.getFooter().getBlocks().size();
        }
        LOGGER.info("[VERIFY] file={} rowGroups={}", path, rowGroups);
        Assert.assertTrue(
                "expected more than one Parquet row group so the reader's row-group loop is exercised, got " + rowGroups
                        + "; raise MANY_ROW_GROUPS_VARIANT_ROW_COUNT or lower MANY_ROW_GROUPS_ROW_GROUP_BYTES",
                rowGroups > 1);
    }

    /**
     * A VARIANT nested inside a struct, alongside an ordinary string sibling.
     * <p>
     * Iceberg cannot resolve a name through a variant at any depth, so neither {@code st.v} nor {@code st.v.bucket}
     * binds — meaning a predicate on the nested variant can never be pushed down. What this fixture establishes is
     * that such a query still <em>works</em>: the values are read and reconstructed, the engine applies the predicate
     * to the rows, and the answer is correct. The sibling {@code st.label} is the control — a predicate on it must
     * still push down, proving a variant next to it does not poison pruning for the whole struct.
     * <p>
     * Written serialized rather than shredded on purpose: sub-field bounds are irrelevant here because nothing can be
     * pruned on a nested variant either way, and serialized keeps the fixture honest about what is being tested.
     */
    private static void writeNestedVariantInStructTable(NessieCatalog catalog) throws Exception {
        Schema schema = new Schema(required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "st",
                        Types.StructType.of(Types.NestedField.optional(3, "v", Types.VariantType.get()),
                                Types.NestedField.optional(4, "label", Types.StringType.get()))));
        Table table = createTable(catalog, NESTED_VARIANT_TABLE_ID, schema, PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());

        GenericRecord template = GenericRecord.create(table.schema());
        GenericRecord structTemplate = GenericRecord.create(table.schema().findField("st").type().asStructType());
        // The nested variant is SHREDDED, so its sub-fields carry manifest bounds. Without that, a predicate on
        // st.v.bucket has nothing to prune against and this fixture could not tell "we decline to push it" apart from
        // "we push it but there are no statistics".
        VariantShreddingFunction nestedShredder = shreddingFunc(bucketVariant(0), null);
        // One row per file, so pruning is observable through EITHER path: st.label has a distinct bound per file,
        // and the shredded st.v sub-fields have their own bounds, so a predicate on the nested variant prunes too.
        AppendFiles append = table.newAppend();
        for (int i = 0; i < NESTED_VARIANT_ROW_COUNT; i++) {
            String path = table.location() + "/data/nested_variant_" + i + ".parquet";
            OutputFile out = table.io().newOutputFile(path);
            Record struct = structTemplate.copy();
            struct.setField("v", bucketVariant(i));
            struct.setField("label", "L" + i);
            Record row = template.copy();
            row.setField("id", i + 1);
            row.setField("st", struct);
            try (FileAppender<Record> writer = Parquet.write(out).schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::create).variantShreddingFunc(nestedShredder).build()) {
                writer.add(row);
            }
            long bytes = out.toInputFile().getLength();
            Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
            append.appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(bytes).withMetrics(metrics).build());
        }
        append.commit();
        LOGGER.info("[WRITE] nestedVariantInStruct committed with {} single-row file(s)", NESTED_VARIANT_ROW_COUNT);
    }

    /**
     * A <b>partitioned</b> table with a shredded VARIANT column. Every other variant fixture is unpartitioned, so
     * nothing else covers partition pruning and variant sub-field pruning acting on the same scan.
     * <p>
     * Buckets 0..11 go one row per file, grouped three consecutive buckets to a partition ({@code grp} = g0..g3), so
     * each mechanism prunes a different amount and the two can be told apart: a predicate on {@code grp} alone leaves
     * one partition's three files, a variant sub-field predicate alone leaves one file across all partitions, and both
     * together still leave exactly one.
     */
    private static void writePartitionedVariantTable(NessieCatalog catalog) throws Exception {
        Schema schema = new Schema(required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "grp", Types.StringType.get()),
                Types.NestedField.optional(3, "variant_field", Types.VariantType.get()));
        Table table = catalog.buildTable(PARTITIONED_VARIANT_TABLE_ID, schema)
                .withPartitionSpec(PartitionSpec.builderFor(schema).identity("grp").build())
                .withProperty(TableProperties.FORMAT_VERSION, "3").create();
        LOGGER.info("[TABLE] name={} location={} spec={}", table.name(), table.location(), table.spec());

        VariantShreddingFunction shredder = shreddingFunc(bucketVariant(0), null);
        GenericRecord template = GenericRecord.create(table.schema());
        AppendFiles append = table.newAppend();
        for (int i = 0; i < PARTITIONED_VARIANT_FILE_COUNT; i++) {
            String group = "g" + (i / PARTITIONED_VARIANT_GROUP_SIZE);
            PartitionData partitionData = new PartitionData(table.spec().partitionType());
            partitionData.set(0, group);
            String path = table.location() + "/data/" + group + "_" + i + ".parquet";
            OutputFile out = table.io().newOutputFile(path);
            Record row = template.copy();
            row.setField("id", i + 1);
            row.setField("grp", group);
            row.setField("variant_field", bucketVariant(i));
            try (FileAppender<Record> writer = Parquet.write(out).schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::create).variantShreddingFunc(shredder).build()) {
                writer.add(row);
            }
            long bytes = out.toInputFile().getLength();
            Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
            append.appendFile(DataFiles.builder(table.spec()).withPath(path).withPartition(partitionData)
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(bytes).withMetrics(metrics).build());
        }
        append.commit();
        LOGGER.info("[WRITE] partitionedVariant committed with {} single-row files across {} partitions",
                PARTITIONED_VARIANT_FILE_COUNT, PARTITIONED_VARIANT_FILE_COUNT / PARTITIONED_VARIANT_GROUP_SIZE);
    }

    /**
     * <b>Two</b> shredded VARIANT columns in one table, each with its own shape. {@code VariantProjectionPlan} is a map
     * keyed by column and {@code VariantPredicateRewriter} resolves the root column per predicate, so both should be
     * handled independently — but every other fixture has exactly one variant column, so nothing tested it. Pruning
     * must work through either column, and projecting one must not drag the other's sub-columns along.
     */
    private static void writeTwoVariantsTable(NessieCatalog catalog) throws Exception {
        Schema schema = new Schema(required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "v1", Types.VariantType.get()),
                Types.NestedField.optional(3, "v2", Types.VariantType.get()));
        Table table = createTable(catalog, TWO_VARIANTS_TABLE_ID, schema, PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());

        VariantMetadata secondMeta = Variants.metadata("code", "score");
        // One typed_value per column: the shredding function is asked per field, so the two shapes stay distinct.
        Type firstTyped = toParquetTypedValue(bucketVariant(0));
        Type secondTyped = toParquetTypedValue(secondVariant(secondMeta, 0));
        VariantShreddingFunction shredder = (fieldId, name) -> "v1".equals(name) ? firstTyped : secondTyped;

        GenericRecord template = GenericRecord.create(table.schema());
        AppendFiles append = table.newAppend();
        for (int i = 0; i < TWO_VARIANTS_FILE_COUNT; i++) {
            String path = table.location() + "/data/two_" + i + ".parquet";
            OutputFile out = table.io().newOutputFile(path);
            Record row = template.copy();
            row.setField("id", i + 1);
            row.setField("v1", bucketVariant(i));
            row.setField("v2", secondVariant(secondMeta, i));
            try (FileAppender<Record> writer = Parquet.write(out).schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::create).variantShreddingFunc(shredder).build()) {
                writer.add(row);
            }
            long bytes = out.toInputFile().getLength();
            Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
            append.appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(bytes).withMetrics(metrics).build());
        }
        append.commit();
        LOGGER.info("[WRITE] twoVariants committed with {} single-row files", TWO_VARIANTS_FILE_COUNT);
    }

    /**
     * Variant columns renamed and then shadowed by a new column of the old name, at the top level, inside a struct, and
     * under a renamed struct. Top level: {@code a} is renamed to {@code b} and a new {@code a} is added. In struct
     * {@code st}: {@code v} is renamed to {@code w} and a new {@code v} is added. Struct {@code p} is renamed to
     * {@code q} and a new struct {@code p} with its own {@code v} is added, so the variant keeps its name and only its
     * parent's name is reused. Files written before the renames still use the old names for field ids 2, 4 and 5, so
     * a reader that matches columns by name instead of by id finds the wrong column there.
     * <p>
     * Three commits come before the renames: {@code old_1} (ids 1, 2, 5), an equality delete on id 2, and
     * {@code old_2} (ids 3, 4). The delete covers only {@code old_1}, so the old files are read both with and without
     * deletes. {@code new_1} (ids 11, 12) is written after the renames and carries every column. In the old files
     * {@code x} and {@code w} are shredded in both variants, and ids 4 and 5 also carry {@code z} in {@code a}'s
     * residual. The snapshot just before the renames is kept for reading the table as it was then.
     */
    private static void writeRenamedVariantTable(NessieCatalog catalog) throws Exception {
        Schema schema = new Schema(required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "a", Types.VariantType.get()),
                Types.NestedField.optional(3, "st",
                        Types.StructType.of(Types.NestedField.optional(4, "v", Types.VariantType.get()))),
                Types.NestedField.optional(5, "p",
                        Types.StructType.of(Types.NestedField.optional(6, "v", Types.VariantType.get()))));
        Table table = createTable(catalog, RENAMED_VARIANT_TABLE_ID, schema, PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());

        VariantMetadata oldMeta = Variants.metadata("w", "x", "z");
        Type xwTyped = toParquetTypedValue(renamedVariant(oldMeta, "x", "x0", "w", 0));
        VariantShreddingFunction oldShredder = (fieldId, name) -> xwTyped;

        AppendFiles first = table.newAppend();
        first.appendFile(writeRenamedVariantFile(table, "old_1.parquet", oldShredder,
                renamedRow(1, "a", renamedVariant(oldMeta, "x", "x1", "w", 1), "st.v", oldStructVariant(oldMeta, 1),
                        "p.v", oldParentVariant(oldMeta, 1)),
                renamedRow(2, "a", renamedVariant(oldMeta, "x", "x2", "w", 2), "st.v", oldStructVariant(oldMeta, 2),
                        "p.v", oldParentVariant(oldMeta, 2)),
                renamedRow(5, "a", renamedVariant(oldMeta, "x", "x5", "w", 5, "z", "z5"), "st.v",
                        oldStructVariant(oldMeta, 5), "p.v", oldParentVariant(oldMeta, 5))));
        first.commit();
        table.newRowDelta().addDeletes(writeUnpartitionedEqualityDelete(table, 2)).commit();
        AppendFiles second = table.newAppend();
        second.appendFile(writeRenamedVariantFile(table, "old_2.parquet", oldShredder,
                renamedRow(3, "a", renamedVariant(oldMeta, "x", "x3", "w", 3), "st.v", oldStructVariant(oldMeta, 3),
                        "p.v", oldParentVariant(oldMeta, 3)),
                renamedRow(4, "a", renamedVariant(oldMeta, "x", "x4", "w", 4, "z", "z4"), "st.v",
                        oldStructVariant(oldMeta, 4), "p.v", oldParentVariant(oldMeta, 4))));
        second.commit();
        TestConstants.Iceberg.renamedVariantPreRenameSnapshotIdValue = table.currentSnapshot().snapshotId();

        table.updateSchema().renameColumn("a", "b").renameColumn("st.v", "w").renameColumn("p", "q").commit();
        table.updateSchema().addColumn("a", Types.VariantType.get()).addColumn("st", "v", Types.VariantType.get())
                .addColumn("p", Types.StructType.of(Types.NestedField.optional(100, "v", Types.VariantType.get())))
                .commit();
        table.refresh();

        VariantMetadata newMeta = Variants.metadata("w", "x", "y");
        Type yTyped = toParquetTypedValue(renamedVariant(newMeta, "y", "y0"));
        // By field id, not name: the renamed q.v and the new p.v are both called v.
        VariantShreddingFunction newShredder =
                (fieldId, name) -> fieldId == 2 || fieldId == 4 || fieldId == 6 ? xwTyped : yTyped;
        AppendFiles third = table.newAppend();
        third.appendFile(writeRenamedVariantFile(table, "new_1.parquet", newShredder,
                renamedRow(11, "b", renamedVariant(newMeta, "x", "x11", "w", 11), "a",
                        renamedVariant(newMeta, "y", "y11"), "st.w", oldStructVariant(newMeta, 11), "st.v",
                        renamedVariant(newMeta, "y", "t11"), "q.v", oldParentVariant(newMeta, 11), "p.v",
                        renamedVariant(newMeta, "y", "p11")),
                renamedRow(12, "b", renamedVariant(newMeta, "x", "x12", "w", 12), "a",
                        renamedVariant(newMeta, "y", "y12"), "st.w", oldStructVariant(newMeta, 12), "st.v",
                        renamedVariant(newMeta, "y", "t12"), "q.v", oldParentVariant(newMeta, 12), "p.v",
                        renamedVariant(newMeta, "y", "p12"))));
        third.commit();
        LOGGER.info("[WRITE] renamedVariant committed; schema now {}", table.schema());
    }

    /** The struct variant's value for row {@code id}: x = "s" + id, w = 100 + id. */
    private static Variant oldStructVariant(VariantMetadata meta, int id) {
        return renamedVariant(meta, "x", "s" + id, "w", 100 + id);
    }

    /** The renamed struct's variant for row {@code id}: x = "q" + id, w = 200 + id. */
    private static Variant oldParentVariant(VariantMetadata meta, int id) {
        return renamedVariant(meta, "x", "q" + id, "w", 200 + id);
    }

    /** Builds an object variant from alternating field names and values (String or Integer). */
    private static Variant renamedVariant(VariantMetadata meta, Object... namesAndValues) {
        ShreddedObject object = Variants.object(meta);
        for (int i = 0; i < namesAndValues.length; i += 2) {
            Object value = namesAndValues[i + 1];
            object.put((String) namesAndValues[i],
                    value instanceof Integer ? Variants.of((Integer) value) : Variants.of((String) value));
        }
        return Variant.of(meta, object);
    }

    /** A row of id plus alternating column paths ("a", or "st.v" for v inside struct st) and variant values. */
    private static Map<String, Object> renamedRow(int id, Object... pathsAndValues) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        for (int i = 0; i < pathsAndValues.length; i += 2) {
            row.put((String) pathsAndValues[i], pathsAndValues[i + 1]);
        }
        return row;
    }

    /** Writes one file in the table's current schema, and checks that every variant column is shredded in it. */
    @SafeVarargs
    private static DataFile writeRenamedVariantFile(Table table, String fileName, VariantShreddingFunction shredder,
            Map<String, Object>... rows) throws Exception {
        String path = table.location() + "/data/" + fileName;
        OutputFile out = table.io().newOutputFile(path);
        GenericRecord template = GenericRecord.create(table.schema());
        try (FileAppender<Record> writer = Parquet.write(out).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).variantShreddingFunc(shredder).build()) {
            for (Map<String, Object> row : rows) {
                Record record = template.copy();
                row.forEach((column, value) -> {
                    int dot = column.indexOf('.');
                    if (dot < 0) {
                        record.setField(column, value);
                        return;
                    }
                    String structName = column.substring(0, dot);
                    Record struct = (Record) record.getField(structName);
                    if (struct == null) {
                        struct = GenericRecord.create(table.schema().findField(structName).type().asStructType());
                        record.setField(structName, struct);
                    }
                    struct.setField(column.substring(dot + 1), value);
                });
                writer.add(record);
            }
        }
        long bytes = out.toInputFile().getLength();
        // The bug only shows when the old column is shredded on disk, so refuse to test a serialized layout.
        try (ParquetFileReader reader = ParquetFileReader.open(parquetInput(table.io().newInputFile(path)))) {
            MessageType fileSchema = reader.getFooter().getFileMetaData().getSchema();
            for (Types.NestedField field : table.schema().columns()) {
                assertRenamedVariantShredded(fileName, field, fileSchema.getType(field.name()));
            }
        }
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        return DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET).withFileSizeInBytes(bytes)
                .withMetrics(metrics).build();
    }

    private static void assertRenamedVariantShredded(String fileName, Types.NestedField field, Type parquetType) {
        if (field.type().typeId() == org.apache.iceberg.types.Type.TypeID.VARIANT) {
            Assert.assertTrue(fileName + ": " + field.name() + " must be shredded",
                    parquetType.asGroupType().containsField("typed_value"));
        } else if (field.type().isStructType()) {
            for (Types.NestedField child : field.type().asStructType().fields()) {
                assertRenamedVariantShredded(fileName, child, parquetType.asGroupType().getType(child.name()));
            }
        }
    }

    /** The second variant column's shape: deliberately unlike bucketVariant so the two cannot be confused. */
    private static Variant secondVariant(VariantMetadata meta, int i) {
        ShreddedObject object = Variants.object(meta);
        object.put("code", Variants.of("c" + i));
        object.put("score", Variants.of(i * 2));
        return Variant.of(meta, object);
    }

    /** Iceberg's canonical typed_value for a value, via the package-private ParquetVariantUtil. */
    private static Type toParquetTypedValue(Variant value) throws Exception {
        Method toParquetSchema = Class.forName("org.apache.iceberg.parquet.ParquetVariantUtil")
                .getDeclaredMethod("toParquetSchema", org.apache.iceberg.variants.VariantValue.class);
        toParquetSchema.setAccessible(true);
        return (Type) toParquetSchema.invoke(null, value.value());
    }

    /**
     * The rows each encoding file carries. It deliberately varies the <b>top-level Variant PhysicalType</b> across
     * rows — an object, a bare int, a bare string, an array, a top-level null value, and a null column — rather than
     * only objects. The shredding schema is object-oriented (derived from the all-types object), so the non-object
     * rows fall to the residual {@code value} and must still reconstruct, exercising the mixed shredded/residual and
     * value-as-variant read paths across several records. Fresh instances per call so the same fixture can be written
     * to more than one file.
     */
    private static List<Variant> variantFixtureRows() {
        List<Variant> rows = new ArrayList<>();
        rows.add(buildVariantAllPhysicalTypes()); // object covering every PhysicalType (shreddable)
        rows.add(Variant.of(Variants.emptyMetadata(), Variants.of(123))); // bare int primitive
        rows.add(Variant.of(Variants.emptyMetadata(), Variants.of("top level string"))); // bare string primitive
        org.apache.iceberg.variants.ValueArray array = Variants.array();
        array.add(Variants.of(10));
        array.add(Variants.of("twenty"));
        array.add(Variants.of(true));
        rows.add(Variant.of(Variants.emptyMetadata(), array)); // top-level array
        rows.add(Variant.of(Variants.emptyMetadata(), Variants.ofNull())); // top-level null value (distinct from null column)
        rows.add(null); // null variant_field column
        return rows;
    }

    private static DataFile writeVariantEncodingFile(Table table, String fileName, int startId, List<Variant> rowValues,
            VariantShreddingFunction shreddingFunc, Set<String> expectedShreddedFields) throws Exception {
        String path = table.location() + "/data/" + fileName;
        OutputFile out = table.io().newOutputFile(path);
        Parquet.WriteBuilder builder =
                Parquet.write(out).schema(table.schema()).createWriterFunc(GenericParquetWriter::create);
        if (shreddingFunc != null) {
            builder = builder.variantShreddingFunc(shreddingFunc);
        }
        GenericRecord template = GenericRecord.create(table.schema());
        int id = startId;
        try (FileAppender<Record> writer = builder.build()) {
            for (Variant value : rowValues) {
                Record row = template.copy();
                row.setField("id", id++);
                row.setField("variant_field", value);
                writer.add(row);
            }
        }
        long bytes = out.toInputFile().getLength();
        // Guard against silently testing serialized data: confirm the file's physical layout on disk matches the
        // intended encoding before any read test is allowed to rely on it.
        assertVariantLayoutOnDisk(table, path, expectedShreddedFields);
        LOGGER.info("[APPEND] file={} sizeBytes={} rows={} shreddedFields={}", path, bytes, rowValues.size(),
                expectedShreddedFields == null ? "(serialized)" : expectedShreddedFields);
        // Attach real metrics so the manifest carries per-subfield lower/upper bounds for the shredded VARIANT
        // column (Iceberg encodes them as a Variant object keyed by normalized JSON path). Without this, the
        // committed file has no bounds at all and Expressions.extract(..) file skipping can never prune, which
        // would make a pushdown test silently prove nothing.
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        return DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET).withFileSizeInBytes(bytes)
                .withMetrics(metrics).build();
    }

    /**
     * Returns a {@link VariantShreddingFunction} for {@code value}. When {@code keep} is {@code null} it fully shreds —
     * every object field is promoted to a typed sub-column, leaving nothing in the object-level residual {@code value}.
     * When {@code keep} names a subset, only those fields are shredded and the rest stay in the residual value (partial
     * shredding). Per-field {@code typed_value} Parquet types come from Iceberg's own
     * {@code ParquetVariantUtil.toParquetSchema} (package-private, reached via reflection) so each of the ~23 Variant
     * PhysicalTypes is encoded exactly as Iceberg expects; the partial variant just keeps a subset of that group's
     * fields. Partial shredding round-trips correctly as of Iceberg 1.11.0 (the residual serialization bug in 1.10.x —
     * issue #15086 / PR #15087 — is fixed).
     */
    private static VariantShreddingFunction shreddingFunc(Variant value, Set<String> keep) throws Exception {
        Method toParquetSchema = Class.forName("org.apache.iceberg.parquet.ParquetVariantUtil")
                .getDeclaredMethod("toParquetSchema", org.apache.iceberg.variants.VariantValue.class);
        toParquetSchema.setAccessible(true);
        GroupType fullTyped = ((Type) toParquetSchema.invoke(null, value.value())).asGroupType();
        Type typedValue;
        if (keep == null) {
            typedValue = fullTyped;
        } else {
            org.apache.parquet.schema.Types.GroupBuilder<GroupType> builder =
                    org.apache.parquet.schema.Types.buildGroup(fullTyped.getRepetition());
            for (Type field : fullTyped.getFields()) {
                if (keep.contains(field.getName())) {
                    builder.addField(field);
                }
            }
            typedValue = builder.named(fullTyped.getName());
        }
        Type tv = typedValue;
        // Single variant column, so fieldId/name are ignored; the same typed_value applies.
        return (fieldId, name) -> tv;
    }

    private static void assertVariantLayoutOnDisk(Table table, String path, Set<String> expectedShreddedFields)
            throws Exception {
        GroupType variant;
        try (ParquetFileReader reader = ParquetFileReader.open(parquetInput(table.io().newInputFile(path)))) {
            MessageType schema = reader.getFooter().getFileMetaData().getSchema();
            variant = schema.getType("variant_field").asGroupType();
        }
        // Every encoding keeps the variant metadata and a value slot (residual for shredded, whole blob for serialized).
        Assert.assertTrue("variant must keep metadata", variant.containsField("metadata"));
        Assert.assertTrue("variant must keep a value blob", variant.containsField("value"));
        if (expectedShreddedFields == null) {
            Assert.assertFalse("serialized variant must NOT have typed_value", variant.containsField("typed_value"));
            LOGGER.info("[VERIFY] file={} confirmed serialized (no typed_value)", path);
            return;
        }
        Assert.assertTrue("shredded variant must have typed_value", variant.containsField("typed_value"));
        GroupType typedValue = variant.getType("typed_value").asGroupType();
        Set<String> actual = new TreeSet<>();
        typedValue.getFields().forEach(field -> actual.add(field.getName()));
        Assert.assertEquals("shredded typed_value fields on disk", new TreeSet<>(expectedShreddedFields), actual);
        LOGGER.info("[VERIFY] file={} confirmed shredded; typed sub-columns={}", path, actual);
    }

    /** Adapts an Iceberg {@link org.apache.iceberg.io.InputFile} to a Parquet InputFile for footer inspection. */
    private static org.apache.parquet.io.InputFile parquetInput(org.apache.iceberg.io.InputFile in) {
        return new org.apache.parquet.io.InputFile() {
            @Override
            public long getLength() throws IOException {
                return in.getLength();
            }

            @Override
            public org.apache.parquet.io.SeekableInputStream newStream() throws IOException {
                org.apache.iceberg.io.SeekableInputStream delegate = in.newStream();
                return new org.apache.parquet.io.DelegatingSeekableInputStream(delegate) {
                    @Override
                    public long getPos() throws IOException {
                        return delegate.getPos();
                    }

                    @Override
                    public void seek(long newPos) throws IOException {
                        delegate.seek(newPos);
                    }
                };
            }
        };
    }

    private static org.apache.iceberg.nessie.NessieCatalog createNessieCatalog() throws Exception {
        LOGGER.info("[CATALOG] Initializing Nessie catalog at {}", NESSIE_URI);
        Map<String, String> properties = new HashMap<>();
        properties.put(IcebergConstants.ICEBERG_SOURCE_PROPERTY_KEY, "NESSIE");
        properties.put(CatalogProperties.CATALOG_IMPL, org.apache.iceberg.nessie.NessieCatalog.class.getName());
        properties.put("uri", NESSIE_URI);
        properties.put("warehouse", NESSIE_WAREHOUSE);
        properties.put(CatalogProperties.FILE_IO_IMPL, IcebergConstants.Aws.S3_FILE_IO);
        properties.put(AwsProperties.CLIENT_FACTORY, EnsureCloseAWSClientFactory.class.getName());
        properties.put(IcebergConstants.ICEBERG_COLLECTION_PROPERTY_PREFIX_INTERNAL
                + AwsConstants.SERVICE_END_POINT_FIELD_NAME, s3Mock.getHttpEndpoint());
        properties.put(IcebergConstants.ICEBERG_COLLECTION_PROPERTY_PREFIX_INTERNAL + AwsConstants.REGION_FIELD_NAME,
                MOCK_SERVER_REGION);
        properties.put(IcebergConstants.ICEBERG_COLLECTION_PROPERTY_PREFIX_INTERNAL + "pathStyleAddressing", "true");
        properties.put(
                IcebergConstants.ICEBERG_COLLECTION_PROPERTY_PREFIX_INTERNAL + AwsConstants.ACCESS_KEY_ID_FIELD_NAME,
                TestConstants.S3_ACCESS_KEY_ID_DEFAULT);
        properties.put(IcebergConstants.ICEBERG_COLLECTION_PROPERTY_PREFIX_INTERNAL
                + AwsConstants.SECRET_ACCESS_KEY_FIELD_NAME, TestConstants.S3_SECRET_ACCESS_KEY_DEFAULT);
        NessieUtils.setNessieCatalogProperties(properties);
        org.apache.iceberg.nessie.NessieCatalog catalog =
                (org.apache.iceberg.nessie.NessieCatalog) IcebergUtils.initializeCatalogOnly(properties);
        LOGGER.info("[CATALOG] Initialized Nessie catalog");
        return catalog;
    }

    private static Schema buildSchemaV1() {
        return new Schema(required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get()),
                Types.NestedField.optional(3, "country", Types.StringType.get()),
                Types.NestedField.optional(4, "booleanValue", Types.BooleanType.get()),
                Types.NestedField.optional(5, "longValue", Types.LongType.get()),
                Types.NestedField.optional(6, "floatValue", Types.FloatType.get()),
                Types.NestedField.optional(7, "doubleValue", Types.DoubleType.get()),
                Types.NestedField.optional(8, "price", Types.DecimalType.of(20, 5)),
                Types.NestedField.optional(9, "info_struct",
                        Types.StructType.of(Types.NestedField.required(201, "x", Types.IntegerType.get()),
                                Types.NestedField.optional(202, "y", Types.StringType.get()))),
                Types.NestedField.optional(10, "tags", Types.ListType.ofOptional(301, Types.StringType.get())),
                Types.NestedField.optional(11, "metrics",
                        Types.MapType.ofOptional(401, 402, Types.StringType.get(), Types.IntegerType.get())),
                Types.NestedField.optional(12, "uuidValue", Types.UUIDType.get()),
                Types.NestedField.optional(13, "fixed16", Types.FixedType.ofLength(16)),
                Types.NestedField.optional(14, "binary_value", Types.BinaryType.get()),
                Types.NestedField.optional(15, "event_date", Types.DateType.get()),
                Types.NestedField.optional(16, "event_time", Types.TimeType.get()));
    }

    private static Schema buildAllTypesSchema() {
        return new Schema(Types.NestedField.optional(1, "bool_field", Types.BooleanType.get()),
                Types.NestedField.optional(2, "byte_field", Types.IntegerType.get()),
                Types.NestedField.optional(3, "short_field", Types.IntegerType.get()),
                Types.NestedField.optional(4, "int_field", Types.IntegerType.get()),
                Types.NestedField.optional(5, "long_field", Types.LongType.get()),
                Types.NestedField.optional(6, "float_field", Types.FloatType.get()),
                Types.NestedField.optional(7, "double_field", Types.DoubleType.get()),
                Types.NestedField.optional(8, "decimal_field", Types.DecimalType.of(10, 4)),
                Types.NestedField.optional(9, "string_field", Types.StringType.get()),
                Types.NestedField.optional(10, "varchar_field", Types.StringType.get()),
                Types.NestedField.optional(11, "char_field", Types.StringType.get()),
                Types.NestedField.optional(12, "uuid_field", Types.UUIDType.get()),
                Types.NestedField.optional(13, "binary_field", Types.BinaryType.get()),
                Types.NestedField.optional(14, "fixed_field", Types.FixedType.ofLength(11)),
                Types.NestedField.optional(15, "date_field", Types.DateType.get()),
                Types.NestedField.optional(16, "time_field", Types.TimeType.get()),
                Types.NestedField.optional(17, "timestamp_field", Types.TimestampType.withZone()),
                Types.NestedField.optional(18, "timestamp_ntz_field", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(19, "timestamp_nano_field", Types.TimestampNanoType.withZone()),
                Types.NestedField.optional(20, "interval_ym_field", Types.IntegerType.get()),
                Types.NestedField.optional(21, "interval_dt_field", Types.LongType.get()),
                Types.NestedField.optional(22, "geometry_field", Types.BinaryType.get()),
                Types.NestedField.optional(23, "geography_field", Types.BinaryType.get()),
                Types.NestedField.optional(24, "struct_field",
                        Types.StructType.of(Types.NestedField.optional(241, "name", Types.StringType.get()),
                                Types.NestedField.optional(242, "age", Types.IntegerType.get()),
                                Types.NestedField.optional(243, "active", Types.BooleanType.get()))),
                Types.NestedField.optional(25, "list_field", Types.ListType.ofOptional(251, Types.StringType.get())),
                Types.NestedField.optional(26, "map_field",
                        Types.MapType.ofOptional(261, 262, Types.StringType.get(), Types.StringType.get())),
                Types.NestedField.optional(27, "variant_field", Types.StringType.get()),
                Types.NestedField.optional(28, "unknown_field", Types.StringType.get()));
    }

    private static PartitionSpec buildPartitionSpec(Schema schema) {
        return PartitionSpec.builderFor(schema).identity("country").build();
    }

    /** Iceberg stores microseconds; {@code ADateTime} holds milliseconds. This is the value before truncation. */
    private static OffsetDateTime utcMicros(long micros) {
        return Instant.EPOCH.plus(micros, ChronoUnit.MICROS).atOffset(ZoneOffset.UTC);
    }

    /**
     * Every temporal type Iceberg has, so a predicate can be aimed at each one separately: {@code date} and
     * {@code time} carry no zone at all, the two {@code *tz} columns are UTC-adjusted and therefore shifted when read
     * through a collection with a timezone, and the two without a zone are wall-clock readings that are never
     * shifted. The point of the table is that the four timestamp columns hold the <em>same instant</em>, so any
     * difference in behaviour between them is the zone handling and nothing else.
     */
    private static Schema temporalZoneSchema() {
        return new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "d", Types.DateType.get()),
                Types.NestedField.optional(3, "t", Types.TimeType.get()),
                Types.NestedField.optional(4, "tsz", Types.TimestampType.withZone()),
                Types.NestedField.optional(5, "tsn", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(6, "tsnz", Types.TimestampNanoType.withZone()),
                Types.NestedField.optional(7, "tsnn", Types.TimestampNanoType.withoutZone()));
    }

    /**
     * One row per data file, so every row is its own file's bound and a mis-framed predicate prunes it outright
     * rather than merely over-reading.
     */
    private static void writeTemporalZoneTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, TEMPORAL_ZONE_TABLE_ID, temporalZoneSchema(), PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        // 2026-03-15T09:00, 03-16T10:00 and 03-17T11:00, all at .123456 UTC. March is PDT (UTC-7) in
        // America/Los_Angeles, so a zone-adjusted column reads back seven hours earlier while a wall-clock column
        // does not. Every row differs in date AND in time of day on purpose: with a shared time of day a predicate
        // on the time column matches all three rows and can no longer tell pruning from no pruning.
        // Rows 4 and 5 are the daylight-saving fall-back of 1 Nov 2026, when 01:00-01:59 local happens twice: row 4
        // is the first pass (PDT, UTC-7) and row 5 the second (PST, UTC-8). Both read back as 01:30:00.123, so a
        // literal naming that reading matches two different stored instants and the display-to-stored mapping is not
        // invertible. The rewrite gives such a predicate up rather than guess, and these two rows are how that is
        // checked end to end.
        // Row 6 is the last millisecond that exists before the spring-forward gap of 8 Mar 2026: it displays as
        // 01:59:59.999, while the widening's upper bound for that literal (02:00:00.000 local) falls in the hour the
        // zone skips. That is the one shape where the two bounds of a single predicate can resolve to different
        // offsets and inverting them would prune everything, so it is pinned rather than reasoned about.
        long[] instants = { 1773565200123456L, 1773655200123456L, 1773745200123456L, 1793521800123456L,
                1793525400123456L, 1772963999999000L };
        AppendFiles append = table.newAppend();
        for (int i = 0; i < instants.length; i++) {
            long micros = instants[i];
            GenericRecord rec = GenericRecord.create(table.schema());
            OffsetDateTime odt = utcMicros(micros);
            rec.setField("id", i + 1);
            rec.setField("d", odt.toLocalDate());
            rec.setField("t", odt.toLocalTime());
            rec.setField("tsz", odt);
            rec.setField("tsn", odt.toLocalDateTime());
            rec.setField("tsnz", odt);
            rec.setField("tsnn", odt.toLocalDateTime());
            String path = table.location() + "/data/tz-" + (i + 1) + ".parquet";
            OutputFile out = table.io().newOutputFile(path);
            try (FileAppender<Record> writer =
                    Parquet.write(out).forTable(table).createWriterFunc(GenericParquetWriter::create).build()) {
                writer.add(rec);
            }
            Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
            append.appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(out.toInputFile().getLength()).withMetrics(metrics).build());
        }
        append.commit();
        LOGGER.info("[WRITE] temporalZone committed with {} single-row files", instants.length);
    }

    /**
     * A {@code time}, a {@code date} and three timestamps, for comparing them with numbers under {@code time-to-int},
     * {@code date-to-int} and {@code timestamp-to-long}, which return them as milliseconds, days and the stored epoch
     * value: microseconds for {@code ts}, nanoseconds for {@code tsnn} and {@code tsnz}. The same number as a long,
     * an int and a double, and a string, are for comparing temporal values with columns that are not temporal.
     */
    private static Schema temporalAsNumberSchema() {
        return new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "t", Types.TimeType.get()),
                Types.NestedField.optional(3, "d", Types.DateType.get()),
                Types.NestedField.optional(4, "ts", Types.TimestampType.withZone()),
                Types.NestedField.optional(5, "tsnn", Types.TimestampNanoType.withoutZone()),
                Types.NestedField.optional(6, "tsnz", Types.TimestampNanoType.withZone()),
                Types.NestedField.optional(7, "l", Types.LongType.get()),
                Types.NestedField.optional(8, "i", Types.IntegerType.get()),
                Types.NestedField.optional(9, "db", Types.DoubleType.get()),
                Types.NestedField.optional(10, "s", Types.StringType.get()));
    }

    private static Record temporalAsNumberRow(Schema schema, int id, Long timeMicros, Integer days, Long tsMicros,
            Long tsNanos, Long number, String string) {
        GenericRecord rec = GenericRecord.create(schema);
        rec.setField("id", id);
        rec.setField("t", timeMicros == null ? null : LocalTime.ofNanoOfDay(timeMicros * 1000));
        rec.setField("d", days == null ? null : LocalDate.ofEpochDay(days));
        rec.setField("ts", tsMicros == null ? null : utcMicros(tsMicros));
        OffsetDateTime atNanos =
                tsNanos == null ? null : Instant.EPOCH.plus(tsNanos, ChronoUnit.NANOS).atOffset(ZoneOffset.UTC);
        rec.setField("tsnn", atNanos == null ? null : atNanos.toLocalDateTime());
        rec.setField("tsnz", atNanos);
        rec.setField("l", number);
        rec.setField("i", number == null ? null : (int) (long) number);
        rec.setField("db", number == null ? null : (double) number);
        rec.setField("s", string);
        return rec;
    }

    /**
     * One row per data file, so each row is its own file's minimum and maximum and a predicate read in the wrong unit
     * skips the file holding it. Iceberg reads a number on a {@code time} column as microseconds and on a
     * {@code timestamp_ns} column as microseconds times 1000, so the values sit where the two readings disagree: row
     * 2's time is 1000 ms, which Iceberg would look for at 1000 us (row 1), and row 2's {@code tsnn} is 5000000 ns,
     * where Iceberg would look for 5000 ns (row 1's). Every value is a single-valued column chunk, so a {@code !=}
     * can also skip a file through its dictionary. Rows 3, 6 and 9 hold values before 1970, rows 3 and 8 times that
     * are not whole milliseconds.
     */
    private static void writeTemporalAsNumberTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, TEMPORAL_AS_NUMBER_TABLE_ID, temporalAsNumberSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        // id, time (us), date (days), ts (us), tsnn and tsnz (ns), l / i / db (one number), s
        Object[][] rows = { { 1, 1_000L, 0, 0L, 5_000L, 11_000L, "00:00:00.001" }, // 00:00:00.001
                { 2, 1_000_000L, 1, 5L, 5_000_000L, 11_500L, "a" }, // 00:00:01
                { 3, 1_000_999L, -1, -1L, -1L, 11_999L, "" }, // 00:00:01.000999, read as 1000 ms
                { 4, 1_800_000_000L, 18271, 1_000L, 0L, 12_000L, "1970-01-01" }, // 00:30
                { 5, 3_600_000_000L, 20000, 1_773_565_200_123_456L, 999L, 10_999L, "z" }, // 01:00
                { 6, 86_399_999_999L, -25000, -1_000_000_000_001L, 1_000L, -1L, null }, // 23:59:59.999999
                { 7, 0L, null, 999L, 1_000_000_001L, 0L, "1970-01-01T00:00:00" }, // midnight
                { 8, 999L, 2, null, 1_773_565_200_123_456_789L, 1L, "b" }, // 00:00:00.000999, read as 0 ms
                { 9, null, 3, 1_000_000L, -1_000_000_000_001L, null, "c" },
                { 10, 500_000L, 4, 2L, null, 5_000L, "d" } }; // 00:00:00.5
        Schema schema = table.schema();
        AppendFiles append = table.newAppend();
        for (Object[] row : rows) {
            int id = (Integer) row[0];
            String path = table.location() + "/data/tan-" + id + ".parquet";
            OutputFile out = table.io().newOutputFile(path);
            try (FileAppender<Record> writer =
                    Parquet.write(out).forTable(table).createWriterFunc(GenericParquetWriter::create).build()) {
                writer.add(temporalAsNumberRow(schema, id, (Long) row[1], (Integer) row[2], (Long) row[3],
                        (Long) row[4], (Long) row[5], (String) row[6]));
            }
            Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
            append.appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(out.toInputFile().getLength()).withMetrics(metrics).build());
        }
        append.commit();
        LOGGER.info("[WRITE] temporalAsNumber committed with {} single-row files", rows.length);
    }

    /**
     * The same columns in one file of many row groups, in ascending order, so the file's bounds hold both readings of
     * a literal and only row-group skipping can drop the rows it names. Row {@code i} (id {@code i + 1}) holds time
     * {@code i * 21.6 s} (12:00 is row 2000, while 43200000 read as microseconds is row 2), {@code tsnn} and
     * {@code tsnz} {@code (i - 2000) * 1000000003 ns} (1000000003 read as microseconds times 1000 is row 3000), and
     * {@code d} {@code i - 2000} days.
     */
    private static void writeTemporalAsNumberRowGroupsTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, TEMPORAL_AS_NUMBER_ROW_GROUPS_TABLE_ID, temporalAsNumberSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        String path = table.location() + "/data/tan-row-groups.parquet";
        OutputFile out = table.io().newOutputFile(path);
        Schema schema = table.schema();
        try (FileAppender<Record> writer =
                Parquet.write(out).forTable(table)
                        .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES,
                                Integer.toString(MANY_ROW_GROUPS_ROW_GROUP_BYTES))
                        .createWriterFunc(GenericParquetWriter::create).build()) {
            for (int i = 0; i < TEMPORAL_AS_NUMBER_ROW_GROUP_ROWS; i++) {
                writer.add(temporalAsNumberRow(schema, i + 1, i * 21_600_000L, i - 2000, (i - 2000) * 1_000_003L,
                        (i - 2000) * 1_000_000_003L, i * 10L, String.format("%04d", i)));
            }
        }
        assertMultipleRowGroups(table, path);
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(out.toInputFile().getLength()).withMetrics(metrics).build()).commit();
        LOGGER.info("[WRITE] temporalAsNumberRowGroups committed: 1 file, {} rows", TEMPORAL_AS_NUMBER_ROW_GROUP_ROWS);
    }

    /**
     * The same instant at both precisions, with and without a zone, and again inside a variant, so a query can aim
     * at each read path separately. The nanosecond columns hold {@code micros * 1000 + 1}: the extra nanosecond never
     * moves a value into another millisecond, but it does give an exact pre-1970 millisecond such as
     * {@code -1000us} a sub-millisecond part at nanosecond scale ({@code -999999ns}).
     */
    private static Schema temporalSchema() {
        return new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "ts", Types.TimestampType.withZone()),
                Types.NestedField.optional(3, "tsn", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(4, "tsnz", Types.TimestampNanoType.withZone()),
                Types.NestedField.optional(5, "tsnn", Types.TimestampNanoType.withoutZone()),
                Types.NestedField.optional(6, "v", Types.VariantType.get()));
    }

    /** Appends one single-row data file, so the row is simultaneously its file's minimum and maximum. */
    private static void appendOneRowFile(Table table, AppendFiles append, String prefix, int id, long micros)
            throws Exception {
        long nanos = Math.addExact(Math.multiplyExact(micros, 1000L), 1L);
        OffsetDateTime atNanos = Instant.EPOCH.plus(nanos, ChronoUnit.NANOS).atOffset(ZoneOffset.UTC);
        GenericRecord rec = GenericRecord.create(table.schema());
        rec.setField("id", id);
        rec.setField("ts", utcMicros(micros));
        rec.setField("tsn", utcMicros(micros).toLocalDateTime());
        rec.setField("tsnz", atNanos);
        rec.setField("tsnn", atNanos.toLocalDateTime());
        VariantMetadata metadata = Variants.metadata("ts", "ntz", "tsn", "ntzn");
        ShreddedObject v = Variants.object(metadata);
        v.put("ts", Variants.ofTimestamptz(micros));
        v.put("ntz", Variants.ofTimestampntz(micros));
        v.put("tsn", Variants.ofTimestamptzNanos(nanos));
        v.put("ntzn", Variants.ofTimestampntzNanos(nanos));
        rec.setField("v", Variant.of(metadata, v));
        String path = table.location() + "/data/" + prefix + id + ".parquet";
        OutputFile out = table.io().newOutputFile(path);
        try (FileAppender<Record> writer =
                Parquet.write(out).forTable(table).createWriterFunc(GenericParquetWriter::create).build()) {
            writer.add(rec);
        }
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        append.appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(out.toInputFile().getLength()).withMetrics(metrics).build());
    }

    /**
     * One file of rows with an equality delete keyed on {@code s.x}, a field of a struct, that removes the keys null, 0
     * and -1. Iceberg hashes the three alike, and its own loader then keeps one of them.
     */
    private static void writeNestedKeyCollisionsTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, NESTED_KEY_COLLISIONS_TABLE_ID,
                new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                        Types.NestedField.optional(2, "s",
                                Types.StructType.of(Types.NestedField.optional(3, "x", Types.LongType.get())))),
                PartitionSpec.unpartitioned());
        Long[] keys = { null, 0L, -1L, 1L, 2L };
        int deletedKeys = 3;
        String path = table.location() + "/data/nested-key-collisions.parquet";
        OutputFile out = table.io().newOutputFile(path);
        try (FileAppender<Record> writer =
                Parquet.write(out).schema(table.schema()).createWriterFunc(GenericParquetWriter::create).build()) {
            for (int i = 0; i < keys.length; i++) {
                Record row = nestedKeyCollisionsRow(table.schema(), keys[i]);
                row.setField("id", i + 1);
                writer.add(row);
            }
        }
        Metrics metrics = ParquetUtil.fileMetrics(table.io().newInputFile(path), MetricsConfig.forTable(table));
        table.newAppend()
                .appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                        .withFileSizeInBytes(out.toInputFile().getLength()).withMetrics(metrics).build())
                .commit();

        Schema deleteSchema = table.schema().select("s.x");
        OutputFile delOut = table.io().newOutputFile(table.location() + "/deletes/delete-nested-key.parquet");
        EqualityDeleteWriter<Record> delWriter = Parquet.writeDeletes(delOut).forTable(table).rowSchema(deleteSchema)
                .withSpec(table.spec())
                .equalityFieldIds(Collections.singletonList(table.schema().findField("s.x").fieldId()))
                .createWriterFunc(GenericParquetWriter::create).buildEqualityWriter();
        try (delWriter) {
            for (int i = 0; i < deletedKeys; i++) {
                delWriter.write(nestedKeyCollisionsRow(deleteSchema, keys[i]));
            }
        }
        table.newRowDelta().addDeletes(delWriter.toDeleteFile()).commit();
        LOGGER.info("[WRITE] nestedKeyCollisions committed: {} rows, {} deleted by s.x", keys.length, deletedKeys);
    }

    private static Record nestedKeyCollisionsRow(Schema schema, Long x) {
        Record struct = GenericRecord.create(schema.findType("s").asStructType());
        struct.setField("x", x);
        Record row = GenericRecord.create(schema);
        row.setField("s", struct);
        return row;
    }

    /**
     * Sub-millisecond timestamps, <b>one row per data file</b>, so every row is its own file's minimum — the shape
     * where an un-widened pushed predicate drops it.
     * <p>
     * Analytics reads these through {@code ADateTime}, which holds milliseconds, so ids 1-3 all read back as
     * {@code 09:00:00.123} and a query for that millisecond must return all three. Ids 5 to 10 sit around the epoch,
     * where narrowing has to floor: {@code -500us} is {@code 1969-12-31T23:59:59.999}, not the epoch, and
     * {@code -1876544us} is {@code 23:59:58.123}, not {@code .124}. Truncating toward zero would move each of them
     * one millisecond later.
     * <p>
     * A wrong answer here is a short result, never an error: if {@code = .123} returns only id 2, the pushed
     * predicate is comparing the literal against untruncated microseconds again.
     */
    private static void writeTemporalPrecisionTable(NessieCatalog catalog) throws Exception {
        Table table =
                createTable(catalog, TEMPORAL_PRECISION_TABLE_ID, temporalSchema(), PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        // id -> stored microseconds; the comment is the millisecond Analytics will see
        long[][] rows = { { 1, 1773565200123456L }, // 2026-03-15T09:00:00.123
                { 2, 1773565200123000L }, // .123  (exactly on the millisecond)
                { 3, 1773565200123999L }, // .123  (last microsecond of it)
                { 4, 1773565200124000L }, // .124  (the next millisecond)
                { 5, 456L }, //              1970-01-01T00:00:00.000
                { 6, -500L }, //             1969-12-31T23:59:59.999
                { 7, -1500L }, //            1969-12-31T23:59:59.998
                { 8, -1876544L }, //         1969-12-31T23:59:58.123
                { 9, -1000L }, //            1969-12-31T23:59:59.999  (exactly on the millisecond)
                { 10, 0L } }; //            1970-01-01T00:00:00.000  (the epoch itself)
        AppendFiles append = table.newAppend();
        for (long[] row : rows) {
            appendOneRowFile(table, append, "tp-", (int) row[0], row[1]);
        }
        append.commit();
        LOGGER.info("[WRITE] temporalPrecision committed with {} single-row files", rows.length);
    }

    /**
     * One data file whose rows share a millisecond, plus an <b>equality delete</b> naming a single microsecond value.
     * <p>
     * The delete file carries its own bounds, so it is pruned by the same pushed predicate as a data file. With an
     * un-widened predicate the delete file is discarded and the deleted row <b>comes back</b> — the failure inverts,
     * and a filter makes more rows appear rather than fewer. Unfiltered the row is correctly gone, so only a query
     * with a predicate on the deleted column shows it.
     */
    private static void writeTemporalEqDeleteTable(NessieCatalog catalog) throws Exception {
        Table table = createTable(catalog, TEMPORAL_EQ_DELETE_TABLE_ID, temporalSchema(),
                PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        long deletedMicros = 1773565200123456L;
        long[][] rows =
                { { 1, 1773565200123000L }, { 2, deletedMicros }, { 3, 1773565200123999L }, { 4, 1773565200500000L } };
        AppendFiles append = table.newAppend();
        for (long[] row : rows) {
            appendOneRowFile(table, append, "ted-", (int) row[0], row[1]);
        }
        append.commit();

        String delPath = table.location() + "/deletes/delete-ts.parquet";
        OutputFile delOut = table.io().newOutputFile(delPath);
        EqualityDeleteWriter<Record> delWriter = Parquet.writeDeletes(delOut).forTable(table)
                .rowSchema(table.schema()).withSpec(table.spec()).equalityFieldIds(Collections.singletonList(2))
                .createWriterFunc(GenericParquetWriter::create).buildEqualityWriter();
        try (delWriter) {
            GenericRecord d = GenericRecord.create(table.schema());
            d.setField("ts", utcMicros(deletedMicros));
            delWriter.write(d);
        }
        RowDelta rowDelta = table.newRowDelta();
        rowDelta.addDeletes(delWriter.toDeleteFile());
        rowDelta.commit();
        LOGGER.info("[WRITE] temporalEqDelete committed: {} rows, equality delete on ts={}us", rows.length,
                deletedMicros);
    }

    /**
     * A format v1 table whose snapshots record no {@code schema-id}, which the spec makes optional. It
     * evolves once: id 1 is written with {@code {id}}, then {@code name} is added and id 2 written with it. The
     * schema ids are then stripped from the snapshots in the metadata file the catalog points at, which is the only
     * way to get such a table from a current writer. Iceberg plans these snapshots with the table's current schema.
     */
    private static void writeNoSchemaIdTable(NessieCatalog catalog) throws Exception {
        Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()));
        Table table = catalog.buildTable(NO_SCHEMA_ID_TABLE_ID, schema).withPartitionSpec(PartitionSpec.unpartitioned())
                .withProperty(TableProperties.FORMAT_VERSION, "1").create();
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        appendNoSchemaIdRow(table, 1, null);
        TestConstants.Iceberg.noSchemaIdSnapshot1IdValue = table.currentSnapshot().snapshotId();
        table.updateSchema().addColumn("name", Types.StringType.get()).commit();
        table.refresh();
        appendNoSchemaIdRow(table, 2, "b");
        table.refresh();

        String metadataLocation = ((BaseTable) table).operations().current().metadataFileLocation();
        ObjectNode metadata;
        try (InputStream in = table.io().newInputFile(metadataLocation).newStream()) {
            metadata = (ObjectNode) OBJECT_MAPPER.readTree(in);
        }
        metadata.withArray("snapshots").forEach(snapshot -> ((ObjectNode) snapshot).remove("schema-id"));
        try (OutputStream out = table.io().newOutputFile(metadataLocation).createOrOverwrite()) {
            out.write(OBJECT_MAPPER.writeValueAsBytes(metadata));
        }
        Table reloaded = catalog.loadTable(NO_SCHEMA_ID_TABLE_ID);
        reloaded.snapshots()
                .forEach(snapshot -> Assert.assertNull(
                        "fixture: snapshot " + snapshot.snapshotId() + " must record no schema id",
                        snapshot.schemaId()));
        LOGGER.info("[WRITE] noSchemaId committed with schema ids stripped from {}", metadataLocation);
    }

    private static void appendNoSchemaIdRow(Table table, int id, String name) throws Exception {
        GenericRecord rec = GenericRecord.create(table.schema());
        rec.setField("id", id);
        if (name != null) {
            rec.setField("name", name);
        }
        String path = table.location() + "/data/nsi-" + id + ".parquet";
        OutputFile out = table.io().newOutputFile(path);
        FileAppender<Record> appender =
                Parquet.write(out).forTable(table).createWriterFunc(GenericParquetWriter::create).build();
        try (FileAppender<Record> writer = appender) {
            writer.add(rec);
        }
        table.newAppend()
                .appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                        .withFileSizeInBytes(out.toInputFile().getLength()).withMetrics(appender.metrics()).build())
                .commit();
    }

    /**
     * Float and decimal values, <b>one row per data file</b>, each sitting where a pushed literal rounded to the column's
     * type lands on it: the decimal {@code 1.23} against {@code 1.225}, which rounds to {@code 1.23}, and the float
     * {@code 0.1f} against the double {@code 0.1}, which rounds to {@code 0.1f}. The engine compares against the literal
     * as written, so a query whose literal Iceberg rounds must still return these rows. Id 4 holds {@code -0.0f}, which
     * the engine treats as equal to zero and Iceberg's bounds order below it. Id 5 holds NaN, which the engine orders
     * above every number and Iceberg's pruning never matches in an ordering comparison.
     */
    private static void writeNumericPrecisionTable(NessieCatalog catalog) throws Exception {
        Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "f", Types.FloatType.get()),
                Types.NestedField.optional(3, "d", Types.DecimalType.of(10, 2)));
        Table table = createTable(catalog, NUMERIC_PRECISION_TABLE_ID, schema, PartitionSpec.unpartitioned());
        LOGGER.info("[TABLE] name={} location={}", table.name(), table.location());
        Object[][] rows = { { 1, 0.1f, "1.22" }, { 2, 0.2f, "1.23" }, { 3, 1.5f, "20.00" }, { 4, -0.0f, "0.00" },
                { 5, Float.NaN, null } };
        AppendFiles append = table.newAppend();
        for (Object[] row : rows) {
            GenericRecord rec = GenericRecord.create(table.schema());
            rec.setField("id", row[0]);
            rec.setField("f", row[1]);
            rec.setField("d", row[2] == null ? null : new BigDecimal((String) row[2]));
            String path = table.location() + "/data/np-" + row[0] + ".parquet";
            OutputFile out = table.io().newOutputFile(path);
            // the writer's own metrics, which carry the NaN count Iceberg prunes NaN by, as a committing engine's do
            FileAppender<Record> appender =
                    Parquet.write(out).forTable(table).createWriterFunc(GenericParquetWriter::create).build();
            try (FileAppender<Record> writer = appender) {
                writer.add(rec);
            }
            append.appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(out.toInputFile().getLength()).withMetrics(appender.metrics()).build());
        }
        append.commit();
        LOGGER.info("[WRITE] numericPrecision committed with {} single-row files", rows.length);
    }

    private static Table createTable(org.apache.iceberg.nessie.NessieCatalog catalog, TableIdentifier id, Schema schema,
            PartitionSpec spec) {
        LOGGER.info("[CREATE] Creating table {} (format v3) ...", id);
        return catalog.buildTable(id, schema).withPartitionSpec(spec).withProperty(TableProperties.FORMAT_VERSION, "3")
                .create();
    }

    private static long writeSnapshot(Table table, GenericRecord template, int start, int end) throws Exception {
        Map<String, List<Record>> groups = groupRowsByCountry(table, template, start, end);
        int fileIndex = 0;
        int totalRows = 0;
        LOGGER.info("[SNAPSHOT] Writing rows {} → {}", start, end);
        for (Map.Entry<String, List<Record>> entry : groups.entrySet()) {
            String country = entry.getKey();
            List<Record> rows = entry.getValue();
            totalRows += rows.size();
            PartitionData pd = partition(table, country);
            String path = table.location() + "/data/" + start + "_" + end + "_p" + (fileIndex++) + ".parquet";
            DataFile df = writeDataFile(table, rows, path, pd);
            table.newAppend().appendFile(df).commit();
            Snapshot snap = table.currentSnapshot();
            LOGGER.info("[APPEND] snapshotId={} snapshotTimestamp={} country={} rows={} file={} sizeBytes={}",
                    snap.snapshotId(), snap.timestampMillis(), country, rows.size(), df.path(), df.fileSizeInBytes());
        }
        LOGGER.info("[SNAPSHOT] Done. snapshotId={} totalRows={}", table.currentSnapshot().snapshotId(), totalRows);
        return table.currentSnapshot().snapshotId();
    }

    private static Map<String, List<Record>> groupRowsByCountry(Table table, GenericRecord template, int start,
            int end) {
        Map<String, List<Record>> groups = new HashMap<>();
        OffsetDateTime base = OffsetDateTime.now(ZoneOffset.UTC);
        for (int i = start; i <= end; i++) {
            Record row = generateRow(table, i, template, base);
            String country = (String) row.getField("country");
            groups.computeIfAbsent(country, k -> new ArrayList<>()).add(row);
        }
        for (Map.Entry<String, List<Record>> entry : groups.entrySet()) {
            LOGGER.info("[GROUP] country={} rows={}", entry.getKey(), entry.getValue().size());
        }
        return groups;
    }

    private static Record generateRow(Table table, int i, GenericRecord template, OffsetDateTime baseTs) {
        Record r = template.copy();
        r.setField("id", i);
        r.setField("name", "User" + i);
        r.setField("country", countryForId(i));
        r.setField("event_date", LocalDate.now());
        r.setField("event_time", LocalTime.now());
        r.setField("booleanValue", i % 2 == 0);
        r.setField("longValue", i * 1000L);
        r.setField("floatValue", i * 0.1f);
        r.setField("doubleValue", i * 0.12345d);
        r.setField("uuidValue", UUID.randomUUID());
        r.setField("fixed16", new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 });
        r.setField("binary_value", ByteBuffer.wrap(new byte[] { 1, 2, 3, 4 }));
        r.setField("price", new BigDecimal("123.45600"));
        GenericRecord struct =
                GenericRecord.create(((Types.StructType) table.schema().findField("info_struct").type()));
        struct.setField("x", i);
        struct.setField("y", "value-" + i);
        r.setField("info_struct", struct);
        r.setField("tags", Arrays.asList("tag1", "tag" + i));
        Map<String, Integer> metrics = new HashMap<>();
        metrics.put("count", i);
        metrics.put("val", i * 2);
        r.setField("metrics", metrics);
        return r;
    }

    private static DataFile writeDataFile(Table table, List<Record> rows, String path, PartitionData pd)
            throws Exception {
        OutputFile out = table.io().newOutputFile(path);
        DataFile dataFile;
        try (FileAppender<Record> writer =
                Parquet.write(out).schema(table.schema()).createWriterFunc(GenericParquetWriter::create).build()) {
            for (Record r : rows) {
                writer.add(r);
            }
        }
        long bytes = out.toInputFile().getLength();
        LOGGER.info("[APPEND] file={} sizeBytes={} rows={}", path, bytes, rows.size());
        dataFile = DataFiles.builder(table.spec()).withPath(path).withPartition(pd).withRecordCount(rows.size())
                .withFileSizeInBytes(bytes).withFormat(FileFormat.PARQUET).build();
        return dataFile;
    }

    private static DeleteFile writePartitionedEqualityDelete(Table table, GenericRecord template, int idToDelete,
            String country) throws Exception {
        PartitionData pd = partition(table, country);
        String delPath = table.location() + "/deletes/delete-eq-" + idToDelete + ".parquet";
        OutputFile delOut = table.io().newOutputFile(delPath);
        EqualityDeleteWriter<Record> delWriter = Parquet.writeDeletes(delOut).forTable(table).rowSchema(table.schema())
                .withSpec(table.spec()).withPartition(pd).equalityFieldIds(Collections.singletonList(1))
                .createWriterFunc(GenericParquetWriter::create).buildEqualityWriter();
        try (delWriter) {
            Record d = template.copy();
            d.setField("id", idToDelete);
            delWriter.write(d);
        }
        DeleteFile deleteFile = delWriter.toDeleteFile();
        LOGGER.info("[DELETE FILE] location={}", deleteFile.location());
        LOGGER.info("[DELETE FILE] content={}", deleteFile.content());
        LOGGER.info("[DELETE FILE] specId={}", deleteFile.specId());
        LOGGER.info("[DELETE FILE] partition={}", deleteFile.partition());
        LOGGER.info("[DELETE FILE] recordCount={}", deleteFile.recordCount());
        LOGGER.info("[DELETE FILE] equalityFieldIds={}", deleteFile.equalityFieldIds());
        return deleteFile;
    }

    private static PartitionData partition(Table table, String country) {
        PartitionData pd = new PartitionData(table.spec().partitionType());
        pd.set(0, country);
        return pd;
    }

    private static String countryForId(int id) {
        String[] countries = { "US", "UK", "DE", "FR", "SA", "JP" };
        return countries[id % countries.length];
    }

    private static void evolveSchemaAddColumn(Table table) {
        LOGGER.info("[SCHEMA EVOLUTION] Adding optional column: evolved_note (string)");
        table.updateSchema().addColumn("evolved_note", Types.StringType.get()).commit();
    }

    private static void writeAllTypesData(Table table) throws Exception {
        LOGGER.info("[WRITE] Writing all_types data from {}", ALL_ICEBERG_TYPES_PATH);
        String json = Files.readString(Paths.get(ALL_ICEBERG_TYPES_PATH));
        JsonNode row = OBJECT_MAPPER.readTree(json);
        GenericRecord template = GenericRecord.create(table.schema());
        List<Record> records = new ArrayList<>();
        Record record = template.copy();
        record.setField("bool_field", row.get("bool_field").asBoolean());
        record.setField("byte_field", row.get("byte_field").asInt());
        record.setField("short_field", row.get("short_field").asInt());
        record.setField("int_field", row.get("int_field").asInt());
        record.setField("long_field", row.get("long_field").asLong());
        record.setField("float_field", (float) row.get("float_field").asDouble());
        record.setField("double_field", row.get("double_field").asDouble());
        record.setField("decimal_field", new BigDecimal(row.get("decimal_field").asText()));
        record.setField("string_field", row.get("string_field").asText());
        record.setField("varchar_field", row.get("varchar_field").asText());
        record.setField("char_field", row.get("char_field").asText());
        record.setField("uuid_field", UUID.fromString(row.get("uuid_field").asText()));
        record.setField("binary_field", ByteBuffer.wrap(Base64.getDecoder().decode(row.get("binary_field").asText())));
        record.setField("fixed_field", Base64.getDecoder().decode(row.get("fixed_field").asText()));
        record.setField("date_field", LocalDate.ofEpochDay(row.get("date_field").asInt()));
        record.setField("time_field", LocalTime.ofNanoOfDay(row.get("time_field").asLong() * 1000));
        record.setField("timestamp_field", OffsetDateTime
                .ofInstant(java.time.Instant.ofEpochMilli(row.get("timestamp_field").asLong() / 1000), ZoneOffset.UTC));
        record.setField("timestamp_ntz_field", java.time.LocalDateTime.parse(row.get("timestamp_ntz_field").asText(),
                java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        record.setField("timestamp_nano_field", OffsetDateTime.ofInstant(
                java.time.Instant.ofEpochSecond(0, row.get("timestamp_nano_field").asLong()), ZoneOffset.UTC));
        record.setField("interval_ym_field", row.get("interval_ym_field").asInt());
        record.setField("interval_dt_field", row.get("interval_dt_field").asLong());
        record.setField("geometry_field",
                ByteBuffer.wrap(Base64.getDecoder().decode(row.get("geometry_field").asText())));
        record.setField("geography_field",
                ByteBuffer.wrap(Base64.getDecoder().decode(row.get("geography_field").asText())));

        GenericRecord struct =
                GenericRecord.create(((Types.StructType) table.schema().findField("struct_field").type()));
        struct.setField("name", row.get("struct_field").get("name").asText());
        struct.setField("age", row.get("struct_field").get("age").asInt());
        struct.setField("active", row.get("struct_field").get("active").asBoolean());
        record.setField("struct_field", struct);

        record.setField("list_field", Arrays.asList(row.get("list_field").get(0).asText(),
                row.get("list_field").get(1).asText(), row.get("list_field").get(2).asText()));
        Map<String, String> mapValues = new HashMap<>();
        mapValues.put("key1", row.get("map_field").get("key1").asText());
        mapValues.put("key2", row.get("map_field").get("key2").asText());
        record.setField("map_field", mapValues);
        record.setField("variant_field", row.get("variant_field").asText());
        record.setField("unknown_field", row.get("unknown_field").isNull() ? null : row.get("unknown_field").asText());
        records.add(record);
        String path = table.location() + "/data/all_types.parquet";
        OutputFile out = table.io().newOutputFile(path);
        try (FileAppender<Record> writer =
                Parquet.write(out).schema(table.schema()).createWriterFunc(GenericParquetWriter::create).build()) {
            for (Record r : records) {
                writer.add(r);
            }
        }
        long bytes = out.toInputFile().getLength();
        LOGGER.info("[APPEND] file={} sizeBytes={} rows={}", path, bytes, records.size());
        DataFile df = DataFiles.builder(table.spec()).withPath(path).withRecordCount(records.size())
                .withFileSizeInBytes(bytes).withFormat(FileFormat.PARQUET).build();
        table.newAppend().appendFile(df).commit();
        LOGGER.info("[WRITE] all_types table committed with {} record(s)", records.size());
    }

    private static void printSnapshotSummary(Table table) {
        LOGGER.info("[SNAPSHOT SUMMARY]");
        Snapshot snap = table.currentSnapshot();
        LOGGER.info("currentSnapshotId={}", snap.snapshotId());
        LOGGER.info("schema={}", table.schema());
        LOGGER.info("spec={}", table.spec());
        LOGGER.info("plannedDataFiles={}", countFiles(table));
    }

    private static int countFiles(Table table) {
        int count = 0;
        for (FileScanTask ignored : table.newScan().planFiles()) {
            count++;
        }
        return count;
    }

    private static void validateCountsWithIceberg(Table table) throws Exception {
        long count = 0;
        try (CloseableIterable<Record> it = IcebergGenerics.read(table).build()) {
            for (Record r : it) {
                count++;
            }
        }
        LOGGER.info("[VALIDATION] IcebergGenerics.read(table) rowCount={} (expected 997)", count);
    }

    private static void ensureNamespace(org.apache.iceberg.nessie.NessieCatalog catalog, Namespace namespace) {
        String[] levels = namespace.levels();
        for (int i = 1; i <= levels.length; i++) {
            Namespace current = Namespace.of(Arrays.copyOf(levels, i));
            if (!catalog.namespaceExists(current)) {
                catalog.createNamespace(current);
                LOGGER.info("[INIT] Namespace created: {}", current);
            } else {
                LOGGER.info("[INIT] Namespace already exists: {}", current);
            }
        }
    }

    @AfterClass
    public static void tearDown() throws Exception {
        LangExecutionUtil.tearDown();
        if (nessie != null) {
            nessie.stop();
            nessie = null;
        }
        LocalCloudUtilAdobeMock.shutdownSilently();
    }
}
