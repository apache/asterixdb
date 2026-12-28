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
package org.apache.asterix.external.input.record.reader.iceberg;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeSet;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Equality deletes keyed on a field of a struct, loaded by {@link FixedKeySafeDeleteLoader}: keys with the same hash
 * are all kept. The loaded set is checked rather than the rows a query returns, since only that shows which keys
 * Iceberg's own loader loses.
 */
public class NestedKeySafeDeleteLoaderTest {

    // Iceberg's in-memory files outlive the catalog, so names are never reused
    private static int tables;

    private InMemoryCatalog catalog;
    private Table table;
    private Schema key;

    @Before
    public void createCatalog() {
        catalog = new InMemoryCatalog();
        catalog.initialize("nested-key-deletes", Map.of());
        catalog.createNamespace(Namespace.of("ns"));
    }

    @After
    public void closeCatalog() throws Exception {
        catalog.close();
    }

    @Test
    public void nullAndZero() throws Exception {
        assertEveryKeyIsLoaded(Types.IntegerType.get(), null, 0);
        assertEveryKeyIsLoaded(Types.LongType.get(), 0L, null);
    }

    @Test
    public void valuesWithTheSameHash() throws Exception {
        assertEveryKeyIsLoaded(Types.LongType.get(), -1L, 0L, 1L, 1L << 32);
        assertEveryKeyIsLoaded(Types.UUIDType.get(), new UUID(0, 0), new UUID(1, 1), new UUID(2, 2));
    }

    @Test
    public void fixedKeys() throws Exception {
        assertEveryKeyIsLoaded(Types.FixedType.ofLength(2), null, new byte[] { 0, 0 }, new byte[] { 0, 1 });
    }

    /** When this fails, Iceberg keeps such keys apart and the wrapper for each row can go. */
    @Test
    public void icebergsOwnLoaderStillLosesAKey() throws Exception {
        List<DeleteFile> deletes = List.of(writeEqualityDelete(Types.LongType.get(), null, 0L));
        Assert.assertEquals(1, new BaseDeleteLoader(this::open).loadEqualityDeletes(deletes, key).size());
    }

    private void assertEveryKeyIsLoaded(Type type, Object... keys) throws Exception {
        List<DeleteFile> deletes = List.of(writeEqualityDelete(type, keys));
        StructLikeSet loaded = new FixedKeySafeDeleteLoader(this::open).loadEqualityDeletes(deletes, key);
        Assert.assertEquals(type + " loaded directly", keys.length, loaded.size());
        StructLikeSet throughCache = new IcebergDeleteCache().newLoader(this::open, new SharedEqualityDeletes())
                .loadEqualityDeletes(deletes, key);
        Assert.assertEquals(type + " loaded through the cache", keys.length, throughCache.size());
    }

    private DeleteFile writeEqualityDelete(Type type, Object... keys) throws Exception {
        String name = "t" + tables++;
        table = catalog.createTable(TableIdentifier.of("ns", name), new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "s", Types.StructType.of(Types.NestedField.optional(3, "k", type)))));
        key = table.schema().select("s.k");
        EqualityDeleteWriter<Record> writer =
                Parquet.writeDeletes(table.io().newOutputFile(table.location() + "/" + name + ".parquet"))
                        .forTable(table).rowSchema(key).createWriterFunc(GenericParquetWriter::create)
                        .equalityFieldIds(List.of(key.findField("s.k").fieldId())).buildEqualityWriter();
        try (EqualityDeleteWriter<Record> open = writer) {
            for (Object value : keys) {
                Record struct = GenericRecord.create(key.findType("s").asStructType());
                struct.setField("k", value);
                Record row = GenericRecord.create(key);
                row.setField("s", struct);
                open.write(row);
            }
        }
        return writer.toDeleteFile();
    }

    private InputFile open(DeleteFile deleteFile) {
        return table.io().newInputFile(deleteFile.location(), deleteFile.fileSizeInBytes());
    }
}
