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
package org.apache.asterix.external.util;

import static org.apache.asterix.common.exceptions.ErrorCode.EXTERNAL_SOURCE_ERROR;
import static org.apache.asterix.common.exceptions.ErrorCode.INVALID_PARAM_VALUE_ALLOWED_VALUE;
import static org.apache.asterix.common.exceptions.ErrorCode.PROPERTY_INVALID_VALUE_TYPE;
import static org.apache.asterix.common.metadata.MetadataConstants.DEFAULT_DATABASE;
import static org.apache.asterix.common.utils.CSVConstants.KEY_DELIMITER;
import static org.apache.asterix.common.utils.CSVConstants.KEY_EMPTY_STRING_AS_NULL;
import static org.apache.asterix.common.utils.CSVConstants.KEY_ESCAPE;
import static org.apache.asterix.common.utils.CSVConstants.KEY_FORCE_QUOTE;
import static org.apache.asterix.common.utils.CSVConstants.KEY_HEADER;
import static org.apache.asterix.common.utils.CSVConstants.KEY_QUOTE;
import static org.apache.asterix.external.util.ExternalDataConstants.DEFINITION_FIELD_NAME;
import static org.apache.asterix.external.util.ExternalDataConstants.DISABLE_SSL_VERIFY_FIELD_NAME;
import static org.apache.asterix.external.util.ExternalDataConstants.ILLEGAL_CHARACTER_HANDLING_FAIL;
import static org.apache.asterix.external.util.ExternalDataConstants.ILLEGAL_CHARACTER_HANDLING_REPLACE;
import static org.apache.asterix.external.util.ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_DATALAKE;
import static org.apache.asterix.external.util.ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_DATALAKE_ALIAS;
import static org.apache.asterix.external.util.ExternalDataConstants.KEY_EXCLUDE;
import static org.apache.asterix.external.util.ExternalDataConstants.KEY_EXTERNAL_SCAN_BUFFER_SIZE;
import static org.apache.asterix.external.util.ExternalDataConstants.KEY_ILLEGAL_CHARACTER_HANDLING;
import static org.apache.asterix.external.util.ExternalDataConstants.KEY_INCLUDE;
import static org.apache.asterix.external.util.ExternalDataConstants.KEY_PATH;
import static org.apache.asterix.external.util.ExternalDataConstants.KEY_RECORD_END;
import static org.apache.asterix.external.util.ExternalDataConstants.KEY_RECORD_START;
import static org.apache.asterix.external.util.aws.s3.S3Utils.configureAwsS3HdfsJobConf;
import static org.apache.asterix.external.util.google.GCSUtils.configureHdfsJobConf;
import static org.apache.asterix.external.util.iceberg.IcebergUtils.isIcebergTable;
import static org.apache.asterix.om.utils.ProjectionFiltrationTypeUtil.ALL_FIELDS_TYPE;
import static org.apache.asterix.om.utils.ProjectionFiltrationTypeUtil.EMPTY_TYPE;
import static org.apache.asterix.runtime.evaluators.functions.StringEvaluatorUtils.RESERVED_REGEX_CHARS;
import static org.apache.hyracks.api.util.ExceptionUtils.getMessageOrToString;
import static org.msgpack.core.MessagePack.Code.ARRAY16;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.DateTimeException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import org.apache.asterix.common.api.IApplicationContext;
import org.apache.asterix.common.exceptions.AsterixException;
import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.asterix.common.exceptions.ErrorCode;
import org.apache.asterix.common.exceptions.RuntimeDataException;
import org.apache.asterix.common.external.IExternalFilterEvaluator;
import org.apache.asterix.common.functions.ExternalFunctionLanguage;
import org.apache.asterix.common.library.ILibrary;
import org.apache.asterix.common.library.ILibraryManager;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.common.metadata.Namespace;
import org.apache.asterix.common.usage.ExternalListingScope;
import org.apache.asterix.common.usage.ListingFilterReason;
import org.apache.asterix.dataflow.data.nontagged.printers.csv.CSVUtils;
import org.apache.asterix.external.api.IDataParserFactory;
import org.apache.asterix.external.api.IExternalDataSourceFactory.DataSourceType;
import org.apache.asterix.external.api.IInputStreamFactory;
import org.apache.asterix.external.api.IRecordReaderFactory;
import org.apache.asterix.external.input.record.reader.abstracts.AbstractExternalInputStreamFactory.IncludeExcludeMatcher;
import org.apache.asterix.external.library.JavaLibrary;
import org.apache.asterix.external.library.msgpack.MessagePackUtils;
import org.apache.asterix.external.util.aws.AwsConstants;
import org.apache.asterix.external.util.aws.s3.S3Constants;
import org.apache.asterix.external.util.aws.s3.S3Utils;
import org.apache.asterix.external.util.azure.AzureConstants;
import org.apache.asterix.external.util.azure.blob.BlobUtils;
import org.apache.asterix.external.util.azure.datalake.DatalakeUtils;
import org.apache.asterix.external.util.google.GCSConstants;
import org.apache.asterix.external.util.google.GCSUtils;
import org.apache.asterix.object.base.AdmArrayNode;
import org.apache.asterix.object.base.AdmObjectNode;
import org.apache.asterix.object.base.AdmStringNode;
import org.apache.asterix.object.base.IAdmNode;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.AUnionType;
import org.apache.asterix.om.types.EnumDeserializer;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.types.TypeTagUtil;
import org.apache.asterix.runtime.evaluators.common.NumberUtils;
import org.apache.asterix.runtime.projection.ExternalDatasetProjectionFiltrationInfo;
import org.apache.asterix.runtime.projection.FunctionCallInformation;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.common.exceptions.NotImplementedException;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.IWarningCollector;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.data.std.api.IValueReference;
import org.apache.hyracks.data.std.primitive.TaggedValuePointable;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.dataflow.common.data.parsers.BooleanParserFactory;
import org.apache.hyracks.dataflow.common.data.parsers.DoubleParserFactory;
import org.apache.hyracks.dataflow.common.data.parsers.FloatParserFactory;
import org.apache.hyracks.dataflow.common.data.parsers.IValueParserFactory;
import org.apache.hyracks.dataflow.common.data.parsers.IntegerParserFactory;
import org.apache.hyracks.dataflow.common.data.parsers.LongParserFactory;
import org.apache.hyracks.dataflow.common.data.parsers.UTF8StringParserFactory;
import org.apache.hyracks.util.StorageUtil;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelEngineException;
import io.delta.kernel.exceptions.KernelException;

public class ExternalDataUtils {

    private static final Set<String> AUTH_FLAGS = Set.of(AwsConstants.INSTANCE_PROFILE_FIELD_NAME,
            GCSConstants.APPLICATION_DEFAULT_CREDENTIALS_FIELD_NAME, AzureConstants.MANAGED_IDENTITY_FIELD_NAME);

    private static final Map<String, String> validTimeZonesMap = new HashMap<>();
    private static final Map<ATypeTag, IValueParserFactory> valueParserFactoryMap = new EnumMap<>(ATypeTag.class);
    private static final int DEFAULT_MAX_ARGUMENT_SZ = 1024 * 1024;
    private static final int HEADER_FUDGE = 64;

    private static final Logger LOGGER = LogManager.getLogger();

    static {
        valueParserFactoryMap.put(ATypeTag.INTEGER, IntegerParserFactory.INSTANCE);
        valueParserFactoryMap.put(ATypeTag.FLOAT, FloatParserFactory.INSTANCE);
        valueParserFactoryMap.put(ATypeTag.DOUBLE, DoubleParserFactory.INSTANCE);
        valueParserFactoryMap.put(ATypeTag.BIGINT, LongParserFactory.INSTANCE);
        valueParserFactoryMap.put(ATypeTag.STRING, UTF8StringParserFactory.INSTANCE);
        valueParserFactoryMap.put(ATypeTag.BOOLEAN, BooleanParserFactory.INSTANCE);
        for (String id : TimeZone.getAvailableIDs()) {
            validTimeZonesMap.put(id.toLowerCase(Locale.ROOT), id);
        }
    }

    private ExternalDataUtils() {
    }

    public static int getOrDefaultBufferSize(Map<String, String> configuration) {
        String bufferSize = configuration.get(KEY_EXTERNAL_SCAN_BUFFER_SIZE);
        return bufferSize != null ? Integer.parseInt(bufferSize) : ExternalDataConstants.DEFAULT_BUFFER_SIZE;
    }

    // Defaults to replace-and-continue; only "fail" opts into failing fast on an illegal character. The value is
    // validated against the allowed set (replace/fail) at DDL time in validate(...), so anything reaching here is
    // already known to be one of those two.
    public static boolean shouldFailOnIllegalCharacter(Map<String, String> configuration) {
        String mode = configuration.get(KEY_ILLEGAL_CHARACTER_HANDLING);
        return ILLEGAL_CHARACTER_HANDLING_FAIL.equalsIgnoreCase(mode);
    }

    // Get a delimiter from the given configuration
    public static char validateGetDelimiter(Map<String, String> configuration) throws HyracksDataException {
        return validateCharOrDefault(configuration, KEY_DELIMITER, ExternalDataConstants.DEFAULT_DELIMITER.charAt(0));
    }

    // Get a quote from the given configuration when the delimiter is given
    // Need to pass delimiter to check whether they share the same character
    public static char validateGetQuote(Map<String, String> configuration, char delimiter) throws HyracksDataException {
        char quote = validateCharOrDefault(configuration, KEY_QUOTE, ExternalDataConstants.DEFAULT_QUOTE.charAt(0));
        validateDelimiterAndQuote(delimiter, quote);
        return quote;
    }

    public static boolean isQuoteNeeded(Map<String, String> configuration) {
        return !CSVUtils.NONE.equalsIgnoreCase(configuration.get(KEY_QUOTE));
    }

    public static char validateGetEscape(Map<String, String> configuration, String format) throws HyracksDataException {
        if (ExternalDataConstants.FORMAT_CSV.equals(format)) {
            return validateCharOrDefault(configuration, KEY_ESCAPE, ExternalDataConstants.CSV_ESCAPE);
        }
        return validateCharOrDefault(configuration, KEY_ESCAPE, ExternalDataConstants.ESCAPE);
    }

    public static char validateGetRecordStart(Map<String, String> configuration) throws HyracksDataException {
        return validateCharOrDefault(configuration, KEY_RECORD_START, ExternalDataConstants.DEFAULT_RECORD_START);
    }

    public static char validateGetRecordEnd(Map<String, String> configuration) throws HyracksDataException {
        return validateCharOrDefault(configuration, KEY_RECORD_END, ExternalDataConstants.DEFAULT_RECORD_END);
    }

    public static void validateDataParserParameters(Map<String, String> configuration) throws AsterixException {
        String parser = configuration.get(ExternalDataConstants.KEY_FORMAT);
        if (parser == null) {
            String parserFactory = configuration.get(ExternalDataConstants.KEY_PARSER_FACTORY);
            if (parserFactory == null) {
                throw AsterixException.create(ErrorCode.PARAMETERS_REQUIRED,
                        ExternalDataConstants.KEY_FORMAT + " or " + ExternalDataConstants.KEY_PARSER_FACTORY);
            }
        }
    }

    public static void validateDataSourceParameters(Map<String, String> configuration) throws AsterixException {
        String reader = configuration.get(ExternalDataConstants.KEY_READER);
        if (reader == null) {
            throw AsterixException.create(ErrorCode.PARAMETERS_REQUIRED, ExternalDataConstants.KEY_READER);
        }
    }

    public static DataSourceType getDataSourceType(Map<String, String> configuration) {
        String reader = configuration.get(ExternalDataConstants.KEY_READER);
        if ((reader != null) && reader.equals(ExternalDataConstants.READER_STREAM)) {
            return DataSourceType.STREAM;
        } else {
            return DataSourceType.RECORDS;
        }
    }

    public static boolean isExternal(String aString) {
        return ((aString != null) && aString.contains(ExternalDataConstants.EXTERNAL_LIBRARY_SEPARATOR)
                && (aString.trim().length() > 1));
    }

    public static String getLibraryName(String aString) {
        return aString.trim().split(FeedConstants.NamingConstants.LIBRARY_NAME_SEPARATOR)[0];
    }

    public static String getExternalClassName(String aString) {
        return aString.trim().split(FeedConstants.NamingConstants.LIBRARY_NAME_SEPARATOR)[1];
    }

    public static IInputStreamFactory createExternalInputStreamFactory(ILibraryManager libraryManager,
            Namespace namespace, String stream) throws HyracksDataException {
        try {
            String libraryName = getLibraryName(stream);
            String className = getExternalClassName(stream);
            ILibrary lib = libraryManager.getLibrary(namespace, libraryName);
            if (lib.getLanguage() != ExternalFunctionLanguage.JAVA) {
                throw new HyracksDataException("Unexpected library language: " + lib.getLanguage());
            }
            ClassLoader classLoader = ((JavaLibrary) lib).getClassLoader();
            return ((IInputStreamFactory) (classLoader.loadClass(className).newInstance()));
        } catch (InstantiationException | IllegalAccessException | ClassNotFoundException e) {
            throw new RuntimeDataException(ErrorCode.UTIL_EXTERNAL_DATA_UTILS_FAIL_CREATE_STREAM_FACTORY, e);
        }
    }

    public static String getDatasetDatabase(Map<String, String> configuration) throws AsterixException {
        return configuration.get(ExternalDataConstants.KEY_DATASET_DATABASE);
    }

    public static DataverseName getDatasetDataverse(Map<String, String> configuration) throws AsterixException {
        return DataverseName.createFromCanonicalForm(configuration.get(ExternalDataConstants.KEY_DATASET_DATAVERSE));
    }

    public static String getParserFactory(Map<String, String> configuration) {
        String parserFactory = configuration.get(ExternalDataConstants.KEY_PARSER);
        if (parserFactory != null) {
            return parserFactory;
        }
        parserFactory = configuration.get(ExternalDataConstants.KEY_FORMAT);
        return parserFactory != null ? parserFactory : configuration.get(ExternalDataConstants.KEY_PARSER_FACTORY);
    }

    public static IValueParserFactory[] getValueParserFactories(ARecordType recordType) {
        int n = recordType.getFieldTypes().length;
        IValueParserFactory[] fieldParserFactories = new IValueParserFactory[n];
        for (int i = 0; i < n; i++) {
            ATypeTag tag = null;
            if (recordType.getFieldTypes()[i].getTypeTag() == ATypeTag.UNION) {
                AUnionType unionType = (AUnionType) recordType.getFieldTypes()[i];
                if (!unionType.isUnknownableType()) {
                    throw new NotImplementedException("Non-optional UNION type is not supported.");
                }
                tag = unionType.getActualType().getTypeTag();
            } else {
                tag = recordType.getFieldTypes()[i].getTypeTag();
            }
            if (tag == null) {
                throw new NotImplementedException("Failed to get the type information for field " + i + ".");
            }
            fieldParserFactories[i] = getParserFactory(tag);
        }
        return fieldParserFactories;
    }

    public static IValueParserFactory getParserFactory(ATypeTag tag) {
        IValueParserFactory vpf = valueParserFactoryMap.get(tag);
        if (vpf == null) {
            throw new NotImplementedException("No value parser factory for fields of type " + tag);
        }
        return vpf;
    }

    public static boolean hasHeader(Map<String, String> configuration) {
        return isTrue(configuration, KEY_HEADER);
    }

    public static boolean isTrue(Map<String, String> configuration, String key) {
        String value = configuration.get(key);
        return value != null && Boolean.valueOf(value);
    }

    // Currently not used.
    public static IRecordReaderFactory<?> createExternalRecordReaderFactory(ILibraryManager libraryManager,
            Map<String, String> configuration) throws AsterixException {
        String readerFactory = configuration.get(ExternalDataConstants.KEY_READER_FACTORY);
        if (readerFactory == null) {
            throw new AsterixException("to use " + ExternalDataConstants.EXTERNAL + " reader, the parameter "
                    + ExternalDataConstants.KEY_READER_FACTORY + " must be specified.");
        }
        String[] libraryAndFactory = readerFactory.split(ExternalDataConstants.EXTERNAL_LIBRARY_SEPARATOR); //TODO(MULTI_PART_DATAVERSE_NAME):REVISIT
        if (libraryAndFactory.length != 2) {
            throw new AsterixException("The parameter " + ExternalDataConstants.KEY_READER_FACTORY
                    + " must follow the format \"DataverseName.LibraryName#ReaderFactoryFullyQualifiedName\"");
        }
        String[] dataverseAndLibrary = libraryAndFactory[0].split("\\.");
        if (dataverseAndLibrary.length != 2) {
            throw new AsterixException("The parameter " + ExternalDataConstants.KEY_READER_FACTORY
                    + " must follow the format \"DataverseName.LibraryName#ReaderFactoryFullyQualifiedName\"");
        }
        DataverseName dataverseName = DataverseName.createSinglePartName(dataverseAndLibrary[0]); //TODO(MULTI_PART_DATAVERSE_NAME):REVISIT
        String libraryName = dataverseAndLibrary[1];
        ILibrary lib;
        try {
            lib = libraryManager.getLibrary(new Namespace(DEFAULT_DATABASE, dataverseName), libraryName);
        } catch (HyracksDataException e) {
            throw new AsterixException("Cannot load library", e);
        }
        if (lib.getLanguage() != ExternalFunctionLanguage.JAVA) {
            throw new AsterixException("Unexpected library language: " + lib.getLanguage());
        }
        ClassLoader classLoader = ((JavaLibrary) lib).getClassLoader();
        try {
            return (IRecordReaderFactory<?>) classLoader.loadClass(libraryAndFactory[1]).newInstance();
        } catch (InstantiationException | IllegalAccessException | ClassNotFoundException e) {
            throw new AsterixException("Failed to create record reader factory", e);
        }
    }

    // Currently not used.
    public static IDataParserFactory createExternalParserFactory(ILibraryManager libraryManager,
            DataverseName dataverse, String parserFactoryName) throws AsterixException {
        try {
            String library = parserFactoryName.substring(0,
                    parserFactoryName.indexOf(ExternalDataConstants.EXTERNAL_LIBRARY_SEPARATOR));
            ILibrary lib;
            try {
                lib = libraryManager.getLibrary(new Namespace(DEFAULT_DATABASE, dataverse), library);
            } catch (HyracksDataException e) {
                throw new AsterixException("Cannot load library", e);
            }
            if (lib.getLanguage() != ExternalFunctionLanguage.JAVA) {
                throw new AsterixException("Unexpected library language: " + lib.getLanguage());
            }
            ClassLoader classLoader = ((JavaLibrary) lib).getClassLoader();
            return (IDataParserFactory) classLoader
                    .loadClass(parserFactoryName
                            .substring(parserFactoryName.indexOf(ExternalDataConstants.EXTERNAL_LIBRARY_SEPARATOR) + 1))
                    .newInstance();
        } catch (InstantiationException | IllegalAccessException | ClassNotFoundException e) {
            throw new AsterixException("Failed to create an external parser factory", e);
        }
    }

    public static boolean isFeed(Map<String, String> configuration) {
        if (!configuration.containsKey(ExternalDataConstants.KEY_IS_FEED)) {
            return false;
        } else {
            return Boolean.parseBoolean(configuration.get(ExternalDataConstants.KEY_IS_FEED));
        }
    }

    public static boolean isLogIngestionEvents(Map<String, String> configuration) {
        if (!isFeed(configuration)) {
            return false;
        }
        if (!configuration.containsKey(ExternalDataConstants.KEY_LOG_INGESTION_EVENTS)) {
            return true;
        } else {
            return Boolean.parseBoolean(configuration.get(ExternalDataConstants.KEY_LOG_INGESTION_EVENTS));
        }
    }

    public static void prepareFeed(Map<String, String> configuration, String databaseName, DataverseName dataverseName,
            String feedName) {
        if (!configuration.containsKey(ExternalDataConstants.KEY_IS_FEED)) {
            configuration.put(ExternalDataConstants.KEY_IS_FEED, ExternalDataConstants.TRUE);
        }
        configuration.putIfAbsent(ExternalDataConstants.KEY_LOG_INGESTION_EVENTS, ExternalDataConstants.TRUE);
        configuration.put(ExternalDataConstants.KEY_DATASET_DATABASE, databaseName);
        configuration.put(ExternalDataConstants.KEY_DATASET_DATAVERSE, dataverseName.getCanonicalForm());
        configuration.put(ExternalDataConstants.KEY_FEED_NAME, feedName);
    }

    public static boolean keepDataSourceOpen(Map<String, String> configuration) {
        if (!configuration.containsKey(ExternalDataConstants.KEY_WAIT_FOR_DATA)) {
            return true;
        }
        return Boolean.parseBoolean(configuration.get(ExternalDataConstants.KEY_WAIT_FOR_DATA));
    }

    public static String getFeedName(Map<String, String> configuration) {
        return configuration.get(ExternalDataConstants.KEY_FEED_NAME);
    }

    public static boolean isRecordWithMeta(Map<String, String> configuration) {
        return configuration.containsKey(ExternalDataConstants.KEY_META_TYPE_NAME);
    }

    public static void setRecordWithMeta(Map<String, String> configuration, String booleanString) {
        configuration.put(ExternalDataConstants.FORMAT_RECORD_WITH_METADATA, booleanString);
    }

    public static boolean isChangeFeed(Map<String, String> configuration) {
        return Boolean.parseBoolean(configuration.get(ExternalDataConstants.KEY_IS_CHANGE_FEED));
    }

    public static boolean isInsertFeed(Map<String, String> configuration) {
        return Boolean.parseBoolean(configuration.get(ExternalDataConstants.KEY_IS_INSERT_FEED));
    }

    public static int getNumberOfKeys(Map<String, String> configuration) throws AsterixException {
        String keyIndexes = configuration.get(ExternalDataConstants.KEY_KEY_INDEXES);
        if (keyIndexes == null) {
            throw AsterixException.create(ErrorCode.PARAMETERS_REQUIRED, ExternalDataConstants.KEY_KEY_INDEXES);
        }
        return keyIndexes.split(",").length;
    }

    public static void setNumberOfKeys(Map<String, String> configuration, int value) {
        configuration.put(ExternalDataConstants.KEY_KEY_SIZE, String.valueOf(value));
    }

    public static void setChangeFeed(Map<String, String> configuration, String booleanString) {
        configuration.put(ExternalDataConstants.KEY_IS_CHANGE_FEED, booleanString);
    }

    public static int[] getPKIndexes(Map<String, String> configuration) {
        String keyIndexes = configuration.get(ExternalDataConstants.KEY_KEY_INDEXES);
        String[] stringIndexes = keyIndexes.split(",");
        int[] intIndexes = new int[stringIndexes.length];
        for (int i = 0; i < stringIndexes.length; i++) {
            intIndexes[i] = Integer.parseInt(stringIndexes[i]);
        }
        return intIndexes;
    }

    public static int[] getPKSourceIndicators(Map<String, String> configuration) {
        String keyIndicators = configuration.get(ExternalDataConstants.KEY_KEY_INDICATORS);
        String[] stringIndicators = keyIndicators.split(",");
        int[] intIndicators = new int[stringIndicators.length];
        for (int i = 0; i < stringIndicators.length; i++) {
            intIndicators[i] = Integer.parseInt(stringIndicators[i]);
        }
        return intIndicators;
    }

    /**
     * Fills the configuration of the external dataset and its adapter with default values if not provided by user.
     *
     * @param configuration external data configuration
     */
    public static void defaultConfiguration(Map<String, String> configuration) {
        String format = configuration.get(ExternalDataConstants.KEY_FORMAT);
        if (format != null) {
            //todo:utsav
            // default quote, escape character for quote and fields delimiter for csv and tsv format
            if (format.equals(ExternalDataConstants.FORMAT_CSV)) {
                configuration.putIfAbsent(KEY_DELIMITER, ExternalDataConstants.DEFAULT_DELIMITER);
                configuration.putIfAbsent(KEY_QUOTE, ExternalDataConstants.DEFAULT_QUOTE);
                configuration.putIfAbsent(KEY_ESCAPE, ExternalDataConstants.DEFAULT_QUOTE);
            } else if (format.equals(ExternalDataConstants.FORMAT_TSV)) {
                configuration.putIfAbsent(KEY_DELIMITER, ExternalDataConstants.TAB_STR);
                configuration.putIfAbsent(KEY_QUOTE, ExternalDataConstants.NULL_STR);
                configuration.putIfAbsent(KEY_ESCAPE, ExternalDataConstants.NULL_STR);
            }
        }
    }

    /**
     * Prepares the configuration of the external data and its adapter by filling the information required by
     * adapters and parsers.
     *
     * @param adapterName   adapter name
     * @param configuration external data configuration
     */
    public static void prepare(String adapterName, Map<String, String> configuration) throws AlgebricksException {
        if (!configuration.containsKey(ExternalDataConstants.KEY_READER)) {
            configuration.put(ExternalDataConstants.KEY_READER, adapterName);
        }
        final String inputFormat = configuration.get(ExternalDataConstants.KEY_INPUT_FORMAT);
        if (ExternalDataConstants.INPUT_FORMAT_PARQUET.equals(inputFormat)) {
            //Parquet supports binary-to-binary conversion. No parsing is required
            configuration.put(ExternalDataConstants.KEY_PARSER, ExternalDataConstants.FORMAT_NOOP);
            configuration.put(ExternalDataConstants.KEY_FORMAT, ExternalDataConstants.FORMAT_PARQUET);
        }
        if (!configuration.containsKey(ExternalDataConstants.KEY_PARSER)
                && configuration.containsKey(ExternalDataConstants.KEY_FORMAT)) {
            configuration.put(ExternalDataConstants.KEY_PARSER, configuration.get(ExternalDataConstants.KEY_FORMAT));
        }

        if (configuration.containsKey(ExternalDataConstants.TABLE_FORMAT)) {
            if (isDeltaTable(configuration)) {
                configuration.put(ExternalDataConstants.KEY_PARSER, ExternalDataConstants.FORMAT_DELTA);
                configuration.put(ExternalDataConstants.KEY_FORMAT, ExternalDataConstants.FORMAT_DELTA);
            }
            if (isIcebergTable(configuration)) {
                return;
            }
            prepareTableFormat(configuration);
        }
    }

    /**
     * Prepares the configuration for data-lake table formats
     *
     * @param configuration external data configuration
     */
    public static boolean isDeltaTable(Map<String, String> configuration) {
        return configuration.containsKey(ExternalDataConstants.TABLE_FORMAT)
                && configuration.get(ExternalDataConstants.TABLE_FORMAT).equals(ExternalDataConstants.FORMAT_DELTA);
    }

    public static void validateDeltaTableProperties(Map<String, String> configuration) throws CompilationException {
        if (!(configuration.get(ExternalDataConstants.KEY_FORMAT) == null
                || configuration.get(ExternalDataConstants.KEY_FORMAT).equals(ExternalDataConstants.FORMAT_PARQUET))) {
            throw new CompilationException(ErrorCode.INVALID_DELTA_TABLE_FORMAT,
                    configuration.get(ExternalDataConstants.KEY_FORMAT));
        }
        if (configuration.containsKey(ExternalDataConstants.KEY_TIMEZONE)) {
            String resolved = resolveTimeZone(configuration.get(ExternalDataConstants.KEY_TIMEZONE));
            configuration.put(ExternalDataConstants.KEY_TIMEZONE, resolved);
        }
    }

    public static void validateDeltaTableExists(IApplicationContext appCtx, Map<String, String> configuration)
            throws AlgebricksException {
        String tableMetadataPath = null;
        JobConf conf = new JobConf();
        if (configuration.get(ExternalDataConstants.KEY_EXTERNAL_SOURCE_TYPE)
                .equals(ExternalDataConstants.KEY_ADAPTER_NAME_AWS_S3)) {
            configureAwsS3HdfsJobConf(appCtx, conf, configuration);
            tableMetadataPath = S3Utils.getPath(configuration);
        } else if (configuration.get(ExternalDataConstants.KEY_EXTERNAL_SOURCE_TYPE)
                .equals(ExternalDataConstants.KEY_ADAPTER_NAME_GCS)) {
            configureHdfsJobConf(conf, configuration);
            tableMetadataPath = GCSUtils.getPath(configuration);
        } else {
            throw new CompilationException(ErrorCode.EXTERNAL_SOURCE_ERROR,
                    "Delta format is not supported for the external source type: "
                            + configuration.get(ExternalDataConstants.KEY_EXTERNAL_SOURCE_TYPE));
        }
        Engine engine = DefaultEngine.create(conf);
        io.delta.kernel.Table table = io.delta.kernel.Table.forPath(engine, tableMetadataPath);
        try {
            table.getLatestSnapshot(engine);
        } catch (KernelException | KernelEngineException e) {
            LOGGER.info("Failed to get latest snapshot for table: {}", tableMetadataPath, e);
            throw CompilationException.create(ErrorCode.EXTERNAL_SOURCE_ERROR, e, getMessageOrToString(e));
        }
    }

    public static void prepareIcebergTableFormat(Map<String, String> configuration, Configuration conf,
            String tableMetadataPath) throws AlgebricksException {
        HadoopTables tables = new HadoopTables(conf);
        Table icebergTable = tables.load(tableMetadataPath);

        if (icebergTable instanceof BaseTable) {
            BaseTable baseTable = (BaseTable) icebergTable;

            int formatVersion = baseTable.operations().current().formatVersion();
            if (formatVersion != ExternalDataConstants.SUPPORTED_ICEBERG_FORMAT_VERSION) {
                throw new AsterixException(ErrorCode.UNSUPPORTED_ICEBERG_FORMAT_VERSION, formatVersion,
                        ExternalDataConstants.SUPPORTED_ICEBERG_FORMAT_VERSION);
            }

            try (CloseableIterable<FileScanTask> fileScanTasks = baseTable.newScan().planFiles()) {

                StringBuilder builder = new StringBuilder();

                for (FileScanTask task : fileScanTasks) {
                    builder.append(",");
                    String path = task.file().path().toString();
                    builder.append(path);
                }

                if (builder.length() > 0) {
                    builder.deleteCharAt(0);
                }

                configuration.put(ExternalDataConstants.KEY_PATH, builder.toString());

            } catch (IOException e) {
                throw new AsterixException(ErrorCode.ERROR_READING_ICEBERG_METADATA, e);
            }

        } else {
            throw new AsterixException(ErrorCode.UNSUPPORTED_ICEBERG_TABLE,
                    "Invalid iceberg base table. Please remove metadata specifiers");
        }
    }

    public static void prepareTableFormat(Map<String, String> configuration) throws AlgebricksException {
        Configuration conf = new Configuration();
        String tableMetadataPath = configuration.get(ExternalDataConstants.TABLE_METADATA_LOCATION);

        // If the table is in S3
        if (configuration.get(ExternalDataConstants.KEY_READER).equals(ExternalDataConstants.KEY_ADAPTER_NAME_AWS_S3)) {
            conf.set(S3Constants.HADOOP_ACCESS_KEY_ID, configuration.get(AwsConstants.ACCESS_KEY_ID_FIELD_NAME));
            conf.set(S3Constants.HADOOP_SECRET_ACCESS_KEY,
                    configuration.get(AwsConstants.SECRET_ACCESS_KEY_FIELD_NAME));
            tableMetadataPath = S3Constants.HADOOP_S3_PROTOCOL + "://"
                    + configuration.get(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME) + '/'
                    + configuration.get(ExternalDataConstants.DEFINITION_FIELD_NAME);
        } else if (configuration.get(ExternalDataConstants.KEY_READER)
                .equals(ExternalDataConstants.KEY_ADAPTER_NAME_HDFS)) {
            conf.set(ExternalDataConstants.KEY_HADOOP_FILESYSTEM_URI,
                    configuration.get(ExternalDataConstants.KEY_HDFS_URL));
            tableMetadataPath = configuration.get(ExternalDataConstants.KEY_HDFS_URL) + '/' + tableMetadataPath;
        }
        // Apache Iceberg table format
        if (configuration.get(ExternalDataConstants.TABLE_FORMAT).equals(ExternalDataConstants.FORMAT_APACHE_ICEBERG)) {
            prepareIcebergTableFormat(configuration, conf, tableMetadataPath);
        }
    }

    /**
     * Normalizes the values of certain parameters of the adapter configuration. This should happen before persisting
     * the metadata (e.g. when creating external datasets or feeds) and when creating an adapter factory.
     *
     * @param configuration external data configuration
     */
    public static void normalize(Map<String, String> configuration) {
        // normalize the "format" parameter
        String paramValue = configuration.get(ExternalDataConstants.KEY_FORMAT);
        if (paramValue != null) {
            String lowerCaseFormat = paramValue.toLowerCase().trim();
            if (ExternalDataConstants.ALL_FORMATS.contains(lowerCaseFormat)) {
                configuration.put(ExternalDataConstants.KEY_FORMAT, lowerCaseFormat);
            }
        }
        // normalize "header" parameter
        putToLowerIfExists(configuration, KEY_HEADER);
        // normalize "redact-warnings" parameter
        putToLowerIfExists(configuration, ExternalDataConstants.KEY_REDACT_WARNINGS);
    }

    /**
     * Validates the parameter values of the adapter configuration. This should happen after normalizing the values.
     *
     * @param configuration external data configuration
     * @throws HyracksDataException HyracksDataException
     */
    public static void validate(Map<String, String> configuration) throws HyracksDataException {
        String format = configuration.get(ExternalDataConstants.KEY_FORMAT);
        String header = configuration.get(KEY_HEADER);
        String forceQuote = configuration.get(KEY_FORCE_QUOTE);
        String emptyFieldAsNull = configuration.get(KEY_EMPTY_STRING_AS_NULL);
        if (format != null && isHeaderRequiredFor(format) && header == null) {
            throw new RuntimeDataException(ErrorCode.PARAMETERS_REQUIRED, KEY_HEADER);
        }
        if (header != null && !isBoolean(header)) {
            throw new RuntimeDataException(ErrorCode.INVALID_REQ_PARAM_VAL, KEY_HEADER, header);
        }
        if (forceQuote != null && !isBoolean(forceQuote)) {
            throw new RuntimeDataException(ErrorCode.INVALID_REQ_PARAM_VAL, KEY_FORCE_QUOTE, forceQuote);
        }
        if (emptyFieldAsNull != null && !isBoolean(emptyFieldAsNull)) {
            throw new RuntimeDataException(ErrorCode.INVALID_REQ_PARAM_VAL, KEY_EMPTY_STRING_AS_NULL, emptyFieldAsNull);
        }
        char delimiter = validateGetDelimiter(configuration);
        validateGetQuote(configuration, delimiter);
        validateGetEscape(configuration, format);
        String value = configuration.get(ExternalDataConstants.KEY_REDACT_WARNINGS);
        if (value != null && !isBoolean(value)) {
            throw new RuntimeDataException(ErrorCode.INVALID_REQ_PARAM_VAL, ExternalDataConstants.KEY_REDACT_WARNINGS,
                    value);
        }
        String illegalCharacterHandling = configuration.get(KEY_ILLEGAL_CHARACTER_HANDLING);
        if (illegalCharacterHandling != null
                && !ILLEGAL_CHARACTER_HANDLING_REPLACE.equalsIgnoreCase(illegalCharacterHandling)
                && !ILLEGAL_CHARACTER_HANDLING_FAIL.equalsIgnoreCase(illegalCharacterHandling)) {
            throw new RuntimeDataException(ErrorCode.INVALID_REQ_PARAM_VAL, KEY_ILLEGAL_CHARACTER_HANDLING,
                    illegalCharacterHandling);
        }
    }

    private static boolean isHeaderRequiredFor(String format) {
        return format.equals(ExternalDataConstants.FORMAT_CSV) || format.equals(ExternalDataConstants.FORMAT_TSV);
    }

    private static boolean isBoolean(String value) {
        return value.equals(ExternalDataConstants.TRUE) || value.equals(ExternalDataConstants.FALSE);
    }

    private static void validateDelimiterAndQuote(char delimiter, char quote) throws RuntimeDataException {
        if (quote == delimiter) {
            throw new RuntimeDataException(ErrorCode.QUOTE_DELIMITER_MISMATCH, quote, delimiter);
        }
    }

    private static char validateCharOrDefault(Map<String, String> configuration, String key, char defaultValue)
            throws HyracksDataException {
        String value = configuration.get(key);
        if (value == null) {
            return defaultValue;
        }
        validateChar(value, key);
        return CSVUtils.extractSingleChar(value);

    }

    public static void validateChar(String parameterValue, String parameterName) throws RuntimeDataException {
        if (parameterName.equals(KEY_QUOTE) && CSVUtils.NONE.equalsIgnoreCase(parameterValue)) {
            return;

        }
        if (parameterValue.length() != 1) {
            throw new RuntimeDataException(ErrorCode.INVALID_CHAR_LENGTH, parameterValue, parameterName);
        }
    }

    private static void putToLowerIfExists(Map<String, String> configuration, String key) {
        String paramValue = configuration.get(key);
        if (paramValue != null) {
            configuration.put(key, paramValue.toLowerCase().trim());
        }
    }

    /**
     * Validates adapter specific external dataset properties. Specific properties for different adapters should be
     * validated here
     *
     * @param configuration properties
     */
    public static void validateAdapterSpecificProperties(Map<String, String> configuration, SourceLocation srcLoc,
            IWarningCollector collector, IApplicationContext appCtx) throws CompilationException {
        String type = configuration.get(ExternalDataConstants.KEY_EXTERNAL_SOURCE_TYPE);

        switch (type) {
            case ExternalDataConstants.KEY_ADAPTER_NAME_AWS_S3:
                S3Utils.validateProperties(appCtx, configuration, srcLoc, collector);
                break;
            case ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_BLOB:
                BlobUtils.validateProperties(configuration, srcLoc, collector, appCtx);
                break;
            case KEY_ADAPTER_NAME_AZURE_DATALAKE, KEY_ADAPTER_NAME_AZURE_DATALAKE_ALIAS:
                DatalakeUtils.validateProperties(configuration, srcLoc, collector, appCtx);
                break;
            case ExternalDataConstants.KEY_ADAPTER_NAME_GCS:
                GCSUtils.validateProperties(appCtx, configuration, srcLoc, collector);
                break;
            case ExternalDataConstants.KEY_ADAPTER_NAME_HDFS:
                HDFSUtils.validateProperties(configuration, srcLoc, collector);
                break;
            default:
                // Nothing needs to be done
                break;
        }
    }

    /**
     * Regex matches all the provided patterns against the provided path
     *
     * @param path path to check against
     * @return {@code true} if all patterns match, {@code false} otherwise
     */
    public static boolean matchPatterns(List<Matcher> matchers, String path) {
        for (Matcher matcher : matchers) {
            if (matcher.reset(path).matches()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Converts the wildcard to proper regex
     *
     * @param pattern wildcard pattern to convert
     * @return regex expression
     */
    public static String patternToRegex(String pattern) {
        int charPosition = 0;
        int patternLength = pattern.length();
        StringBuilder stuffBuilder = new StringBuilder();
        StringBuilder result = new StringBuilder();

        while (charPosition < patternLength) {
            char c = pattern.charAt(charPosition);
            charPosition++;

            switch (c) {
                case '*':
                    result.append(".*");
                    break;
                case '?':
                    result.append(".");
                    break;
                case '[':
                    int closingBracketPosition = charPosition;
                    if (closingBracketPosition < patternLength && pattern.charAt(closingBracketPosition) == '!') {
                        closingBracketPosition++;
                    }

                    // 2 cases can happen here:
                    // 1- Empty character class [] which is invalid for java, so treat ] as literal and find another
                    // closing bracket, if no closing bracket is found, the whole thing is a literal
                    // 2- Negated empty class [!] converted to [^] which is invalid for java, so treat ] as literal and
                    // find another closing bracket, if no closing bracket is found, the whole thing is a literal
                    if (closingBracketPosition < patternLength && pattern.charAt(closingBracketPosition) == ']') {
                        closingBracketPosition++;
                    }

                    // No [] and [!] cases, search for the closing bracket
                    while (closingBracketPosition < patternLength && pattern.charAt(closingBracketPosition) != ']') {
                        closingBracketPosition++;
                    }

                    // No closing bracket found (or [] or [!]), escape the opening bracket, treat it as literals
                    if (closingBracketPosition >= patternLength) {
                        result.append("\\[");
                    } else {
                        // Found closing bracket, get the stuff in between the found the character class ("[" and "]")
                        String stuff = pattern.substring(charPosition, closingBracketPosition);

                        stuffBuilder.setLength(0);
                        int stuffCharPos = 0;

                        // If first character in the character class is "!" then convert it to "^"
                        if (stuff.charAt(0) == '!') {
                            stuffBuilder.append('^');
                            stuffCharPos++; // ignore first character when escaping metacharacters next step
                        }

                        for (; stuffCharPos < stuff.length(); stuffCharPos++) {
                            char stuffChar = stuff.charAt(stuffCharPos);
                            if (stuffChar != '-' && Arrays.binarySearch(RESERVED_REGEX_CHARS, stuffChar) >= 0) {
                                stuffBuilder.append("\\");
                            }
                            stuffBuilder.append(stuffChar);
                        }

                        String stuffEscaped = stuffBuilder.toString();

                        // Escape the set operations
                        stuffEscaped = stuffEscaped.replace("&&", "\\&\\&").replace("~~", "\\~\\~")
                                .replace("||", "\\|\\|").replace("--", "\\-\\-");

                        result.append("[").append(stuffEscaped).append("]");
                        charPosition = closingBracketPosition + 1;
                    }
                    break;
                default:
                    if (Arrays.binarySearch(RESERVED_REGEX_CHARS, c) >= 0) {
                        result.append("\\");
                    }
                    result.append(c);
                    break;
            }
        }

        return result.toString();
    }

    /**
     * Adjusts the prefix (if needed) and returns it
     *
     * @param configuration configuration
     */
    public static String getPrefix(Map<String, String> configuration) throws CompilationException {
        return getPrefix(configuration, true, true);
    }

    public static String getPrefix(Map<String, String> configuration, boolean appendSlash, boolean failSlashAtStart)
            throws CompilationException {
        String root = configuration.get(ExternalDataPrefix.PREFIX_ROOT_FIELD_NAME);
        String definition = configuration.get(ExternalDataConstants.DEFINITION_FIELD_NAME);
        String subPath = configuration.get(ExternalDataConstants.SUBPATH);

        boolean hasRoot = root != null;
        boolean hasDefinition = definition != null && !definition.isEmpty();
        boolean hasSubPath = subPath != null && !subPath.isEmpty();

        // prefix cannot start with a "/"
        if (failSlashAtStart && hasDefinition && definition.startsWith("/")) {
            throw new CompilationException(ErrorCode.PREFIX_SHOULD_NOT_START_WITH_SLASH, definition);
        }

        // if computed fields are used, subpath will not take effect. we can tell if we're using a computed field or
        // not by checking if the root matches the definition or not, they never match if computed fields are used
        if (hasRoot && hasDefinition && !root.equals(definition)) {
            return appendSlash(root, appendSlash);
        }

        if (hasDefinition && !hasSubPath) {
            return appendSlash(definition, appendSlash);
        }
        String fullPath = "";
        if (hasSubPath) {
            if (!hasDefinition) {
                fullPath = subPath.startsWith("/") ? subPath.substring(1) : subPath;
            } else {
                // concatenate definition + subPath:
                if (definition.endsWith("/") && subPath.startsWith("/")) {
                    subPath = subPath.substring(1);
                } else if (!definition.endsWith("/") && !subPath.startsWith("/")) {
                    definition = definition + "/";
                }
                fullPath = definition + subPath;
            }
            fullPath = appendSlash(fullPath, appendSlash);
        }
        return fullPath;
    }

    public static String appendSlash(String string, boolean appendSlash) {
        return appendSlash && !string.isEmpty() ? string + (!string.endsWith("/") ? "/" : "") : string;
    }

    /**
     * @param configuration configuration map
     * @throws CompilationException Compilation exception
     */
    public static void validateIncludeExclude(Map<String, String> configuration) throws CompilationException {
        // Ensure that include and exclude are not provided at the same time + ensure valid format or property
        List<Map.Entry<String, String>> includes = new ArrayList<>();
        List<Map.Entry<String, String>> excludes = new ArrayList<>();

        // Accepted formats are include, include#1, include#2, ... etc, same for excludes
        for (Map.Entry<String, String> entry : configuration.entrySet()) {
            String key = entry.getKey();

            if (key.equals(ExternalDataConstants.KEY_INCLUDE)) {
                includes.add(entry);
            } else if (key.equals(ExternalDataConstants.KEY_EXCLUDE)) {
                excludes.add(entry);
            } else if (key.startsWith(ExternalDataConstants.KEY_INCLUDE)
                    || key.startsWith(ExternalDataConstants.KEY_EXCLUDE)) {

                // Split by the "#", length should be 2, left should be include/exclude, right should be integer
                String[] splits = key.split("#");

                if (key.startsWith(ExternalDataConstants.KEY_INCLUDE) && splits.length == 2
                        && splits[0].equals(ExternalDataConstants.KEY_INCLUDE)
                        && NumberUtils.isIntegerNumericString(splits[1])) {
                    includes.add(entry);
                } else if (key.startsWith(ExternalDataConstants.KEY_EXCLUDE) && splits.length == 2
                        && splits[0].equals(ExternalDataConstants.KEY_EXCLUDE)
                        && NumberUtils.isIntegerNumericString(splits[1])) {
                    excludes.add(entry);
                } else {
                    throw new CompilationException(ErrorCode.INVALID_PROPERTY_FORMAT, key);
                }
            }
        }

        // Ensure either include or exclude are provided, but not both of them
        if (!includes.isEmpty() && !excludes.isEmpty()) {
            throw new CompilationException(ErrorCode.PARAMETERS_NOT_ALLOWED_AT_SAME_TIME,
                    ExternalDataConstants.KEY_INCLUDE, ExternalDataConstants.KEY_EXCLUDE);
        }
    }

    public static IncludeExcludeMatcher getIncludeExcludeMatchers(Map<String, String> configuration)
            throws CompilationException {
        // ensure validity of include/exclude matchers
        validateIncludeExclude(configuration);

        // Get and compile the patterns for include/exclude if provided
        List<Matcher> includeMatchers = new ArrayList<>();
        List<Matcher> excludeMatchers = new ArrayList<>();
        String pattern = null;
        try {
            for (Map.Entry<String, String> entry : configuration.entrySet()) {
                if (entry.getKey().startsWith(KEY_INCLUDE)) {
                    pattern = entry.getValue();
                    includeMatchers.add(Pattern.compile(patternToRegex(pattern)).matcher(""));
                } else if (entry.getKey().startsWith(KEY_EXCLUDE)) {
                    pattern = entry.getValue();
                    excludeMatchers.add(Pattern.compile(patternToRegex(pattern)).matcher(""));
                }
            }
        } catch (PatternSyntaxException ex) {
            throw new CompilationException(ErrorCode.INVALID_REGEX_PATTERN, pattern);
        }

        IncludeExcludeMatcher includeExcludeMatcher;
        if (!includeMatchers.isEmpty()) {
            includeExcludeMatcher =
                    new IncludeExcludeMatcher(includeMatchers, (matchers1, key) -> matchPatterns(matchers1, key));
        } else if (!excludeMatchers.isEmpty()) {
            includeExcludeMatcher =
                    new IncludeExcludeMatcher(excludeMatchers, (matchers1, key) -> !matchPatterns(matchers1, key));
        } else {
            includeExcludeMatcher = new IncludeExcludeMatcher(Collections.emptyList(), (matchers1, key) -> true);
        }

        return includeExcludeMatcher;
    }

    public static boolean supportsPushdown(Map<String, String> properties) {
        //Currently, only Apache Parquet/Delta/Iceberg table format is supported
        return isParquetFormat(properties) || isDeltaTable(properties) || isIcebergTable(properties);
    }

    public static String resolveTimeZone(String timeZoneId) throws CompilationException {
        String canonical = validTimeZonesMap.get(timeZoneId.toLowerCase(Locale.ROOT));
        if (canonical != null) {
            return canonical;
        }
        try {
            return parseOffsetZoneId(timeZoneId).getId();
        } catch (Exception e) {
            throw CompilationException.create(ErrorCode.INVALID_TIMEZONE, e, timeZoneId);
        }
    }

    /**
     * The {@link ZoneId#of} step shared by {@link #resolveTimeZone} and {@link #resolveTimeZoneOrUnset} -- one
     * helper so the two cannot drift. Only offset forms ({@code GMT+05:30}, {@code UTC-8}, {@code +05:30},
     * {@code Z}) reach here: every region and legacy short id is caught by the canonical lookup before it.
     * <p>
     * Retried upper-cased so the offset forms are accepted case-insensitively, the way region ids already are;
     * {@code gmt+05:30} means exactly what {@code GMT+05:30} means. The as-is attempt runs first, so nothing that
     * resolves today resolves differently. Upper-casing cannot mis-resolve anything: no region id survives the
     * canonical lookup to get here, and case carries no meaning in an offset.
     *
     * @throws DateTimeException when neither spelling is a zone id
     */
    private static ZoneId parseOffsetZoneId(String timeZoneId) {
        try {
            return ZoneId.of(timeZoneId);
        } catch (DateTimeException e) {
            return ZoneId.of(timeZoneId.toUpperCase(Locale.ROOT));
        }
    }

    /**
     * Resolves a configured timezone id on the read path, in the same order {@link #resolveTimeZone} validates
     * it: a canonical id matched case-insensitively, then an offset form {@link ZoneId} understands. Keep the
     * two in step -- an id accepted at DDL time that resolves differently here is silently wrong data.
     * <p>
     * Widens, never narrows. Every id {@code TimeZone.getTimeZone} resolves today is matched by the first step
     * and keeps its exact offset, including the short ids ({@code EST}, {@code IST}, ...) that {@code
     * ZoneId.of} rejects outright. What changes is only what previously fell through to GMT: case variants and
     * the bare-offset forms.
     * <p>
     * Returns {@code null} for an unrecognised id rather than throwing -- read as "unset", which is the offset
     * those ids already got. A collection created before the DDL-time check existed must keep reading.
     *
     * @param timeZoneId configured id, possibly null or empty
     * @return the resolved zone, or {@code null} when unset or unrecognised
     */
    /**
     * Resolves a configured timezone for the read path and reports it when it cannot be resolved, so a
     * collection whose timezone is being ignored says so instead of silently reading UTC-adjusted values with no
     * offset. An absent or empty id is not reported: it means no timezone was asked for.
     *
     * @param timeZoneId  configured id, possibly null or empty
     * @param warningSink where to deliver the warning; readers differ in how theirs reaches the user
     * @return the resolved zone, or {@code null} when unset or unresolvable
     */
    public static TimeZone resolveTimeZoneOrWarn(String timeZoneId, Consumer<Warning> warningSink) {
        TimeZone resolved = resolveTimeZoneOrUnset(timeZoneId);
        // This warning is for collections that pre-existed before the DDL check, so they continue reading. But all
        // new collections will fail at creation time if an invalid timezone is used.
        if (resolved == null && timeZoneId != null && !timeZoneId.isEmpty()) {
            warningSink.accept(
                    Warning.of(null, ErrorCode.TIME_ZONE_ID_IGNORED, timeZoneId, ExternalDataConstants.KEY_TIMEZONE));
        }
        return resolved;
    }

    public static TimeZone resolveTimeZoneOrUnset(String timeZoneId) {
        if (timeZoneId == null || timeZoneId.isEmpty()) {
            return null;
        }
        String canonical = validTimeZonesMap.get(timeZoneId.toLowerCase(Locale.ROOT));
        if (canonical != null) {
            return TimeZone.getTimeZone(canonical);
        }
        try {
            return TimeZone.getTimeZone(parseOffsetZoneId(timeZoneId));
        } catch (DateTimeException e) {
            return null;
        }
    }

    public static void validateParquetTypeAndConfiguration(Map<String, String> properties,
            ARecordType datasetRecordType) throws CompilationException {
        if (isParquetFormat(properties)) {
            if (datasetRecordType.getFieldTypes().length != 0) {
                throw new CompilationException(ErrorCode.UNSUPPORTED_TYPE_FOR_PARQUET, datasetRecordType.getTypeName());
            } else if (properties.containsKey(ExternalDataConstants.KEY_TIMEZONE)) {
                String resolved = resolveTimeZone(properties.get(ExternalDataConstants.KEY_TIMEZONE));
                properties.put(ExternalDataConstants.KEY_TIMEZONE, resolved);
            }
            validateBoolean(properties, ExternalDataConstants.ParquetOptions.ROW_GROUP_FILTER);
            validateBoolean(properties, ExternalDataConstants.ParquetOptions.TIMESTAMP_AS_LONG);
            validateBoolean(properties, ExternalDataConstants.ParquetOptions.DATE_AS_INT);
            validateBoolean(properties, ExternalDataConstants.ParquetOptions.TIME_AS_INT);
        }
    }

    /**
     * Rejects anything but true or false at DDL time. Empty is rejected too, since {@code parseBoolean} would read
     * it as a silent off.
     */
    private static void validateBoolean(Map<String, String> properties, String propertyName)
            throws CompilationException {
        String value = properties.get(propertyName);
        if (value == null) {
            return;
        }
        if (!ExternalDataConstants.TRUE.equalsIgnoreCase(value)
                && !ExternalDataConstants.FALSE.equalsIgnoreCase(value)) {
            throw new CompilationException(ErrorCode.INVALID_REQ_PARAM_VAL, propertyName, value);
        }
    }

    public static boolean isParquetFormat(Map<String, String> properties) {
        String inputFormat = properties.get(ExternalDataConstants.KEY_INPUT_FORMAT);
        return ExternalDataConstants.CLASS_NAME_PARQUET_INPUT_FORMAT.equals(inputFormat)
                || ExternalDataConstants.INPUT_FORMAT_PARQUET.equals(inputFormat)
                || ExternalDataConstants.FORMAT_PARQUET.equals(properties.get(ExternalDataConstants.KEY_FORMAT));
    }

    public static void validateAvroTypeAndConfiguration(Map<String, String> properties, ARecordType datasetRecordType)
            throws CompilationException {
        if (isAvroFormat(properties)) {
            if (datasetRecordType.getFieldTypes().length != 0) {
                throw new CompilationException(ErrorCode.UNSUPPORTED_TYPE_FOR_AVRO, datasetRecordType.getTypeName());
            }
            String timeZoneId = properties.get(ExternalDataConstants.KEY_TIMEZONE);
            // An empty value means "unset", as AvroConverterContext also treats it, so it is left alone rather
            // than rejected. The resolved id is stored back to match the parquet and delta validators.
            if (timeZoneId != null && !timeZoneId.isEmpty()) {
                properties.put(ExternalDataConstants.KEY_TIMEZONE, resolveTimeZone(timeZoneId));
            }
        }
    }

    public static boolean isAvroFormat(Map<String, String> properties) {
        return ExternalDataConstants.FORMAT_AVRO.equals(properties.get(ExternalDataConstants.KEY_FORMAT));
    }

    public static void setExternalDataProjectionInfo(ExternalDatasetProjectionFiltrationInfo projectionInfo,
            Map<String, String> properties) throws IOException {
        properties.put(ExternalDataConstants.KEY_REQUESTED_FIELDS,
                serializeExpectedTypeToString(projectionInfo.getProjectedType()));
        properties.put(ExternalDataConstants.KEY_HADOOP_ASTERIX_FUNCTION_CALL_INFORMATION,
                serializeFunctionCallInfoToString(projectionInfo.getFunctionCallInfoMap()));
    }

    /**
     * Serialize {@link ARecordType} as Base64 string to pass it to {@link org.apache.hadoop.conf.Configuration}
     *
     * @param expectedType expected type
     * @return the expected type as Base64 string
     */
    private static String serializeExpectedTypeToString(ARecordType expectedType) throws IOException {
        if (expectedType == EMPTY_TYPE || expectedType == ALL_FIELDS_TYPE) {
            //Return the type name of EMPTY_TYPE and ALL_FIELDS_TYPE
            return expectedType.getTypeName();
        }
        ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
        DataOutputStream dataOutputStream = new DataOutputStream(byteArrayOutputStream);
        Base64.Encoder encoder = Base64.getEncoder();
        ExternalDatasetProjectionFiltrationInfo.writeTypeField(expectedType, dataOutputStream);
        return encoder.encodeToString(byteArrayOutputStream.toByteArray());
    }

    /**
     * Serialize {@link FunctionCallInformation} map as Base64 string to pass it to
     * {@link org.apache.hadoop.conf.Configuration}
     *
     * @param functionCallInfoMap function information map
     * @return function information map as Base64 string
     */
    static String serializeFunctionCallInfoToString(Map<String, FunctionCallInformation> functionCallInfoMap)
            throws IOException {
        ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
        DataOutputStream dataOutputStream = new DataOutputStream(byteArrayOutputStream);
        Base64.Encoder encoder = Base64.getEncoder();
        ExternalDatasetProjectionFiltrationInfo.writeFunctionCallInformationMapField(functionCallInfoMap,
                dataOutputStream);
        return encoder.encodeToString(byteArrayOutputStream.toByteArray());
    }

    public static int roundUpToNearestFrameSize(int size, int framesize) {
        return ((size / framesize) + 1) * framesize;
    }

    public static int getArgBufferSize() {
        int maxArgSz = DEFAULT_MAX_ARGUMENT_SZ + HEADER_FUDGE;
        String userArgSz = System.getProperty("udf.buf.size");
        if (userArgSz != null) {
            long parsedSize = StorageUtil.getByteValue(userArgSz) + HEADER_FUDGE;
            if (parsedSize < Integer.MAX_VALUE && parsedSize > 0) {
                maxArgSz = (int) parsedSize;
            }
        }
        return maxArgSz;
    }

    public static Optional<String> getFirstNotNull(Map<String, String> configuration, String... parameters) {
        return Arrays.stream(parameters).filter(field -> configuration.get(field) != null).findFirst();
    }

    /**
     * Whether an authentication flag, such as {@code instanceProfile}, is set. The flag takes {@code true} or
     * {@code false} in any letter case, and is not set when absent.
     *
     * @throws CompilationException if the flag has any other value
     */
    public static boolean isAuthFlagSet(Map<String, String> configuration, String flag) throws CompilationException {
        return validateAndGetBooleanProperty(flag, configuration.get(flag));
    }

    /**
     * As {@link #getFirstNotNull}, except that an authentication flag is provided only when it is set: a flag set to
     * {@code false} selects no authentication method, and so conflicts with none.
     */
    public static Optional<String> getFirstProvided(Map<String, String> configuration, String... parameters)
            throws CompilationException {
        for (String parameter : parameters) {
            boolean provided = AUTH_FLAGS.contains(parameter) ? isAuthFlagSet(configuration, parameter)
                    : configuration.get(parameter) != null;
            if (provided) {
                return Optional.of(parameter);
            }
        }
        return Optional.empty();
    }

    public static ATypeTag peekArgument(IAType type, IValueReference valueReference, TaggedValuePointable pointy)
            throws HyracksDataException {
        ATypeTag tag = type.getTypeTag();
        if (tag == ATypeTag.ANY) {
            pointy.set(valueReference);
            ATypeTag rtTypeTag = EnumDeserializer.ATYPETAGDESERIALIZER.deserialize(pointy.getTag());
            IAType rtType = TypeTagUtil.getBuiltinTypeByTag(rtTypeTag);
            return MessagePackUtils.peekUnknown(rtType);
        } else {
            return MessagePackUtils.peekUnknown(type);
        }
    }

    public static void setVoidArgument(ArrayBackedValueStorage argHolder) throws IOException {
        argHolder.getDataOutput().writeByte(ARRAY16);
        argHolder.getDataOutput().writeShort((short) 0);
    }

    /**
     * Tests the provided key against all the provided predicates/evaluators and return true if they all pass. A key
     * that fails is recorded, with the test it failed, in the {@link ExternalListingScope} open on this thread.
     *
     * @param key                key
     * @param predicate          predicate
     * @param matchers           matchers
     * @param externalDataPrefix external data prefix
     * @param evaluator          evaluator
     * @return true if key passes all tests, false otherwise
     */
    public static boolean evaluate(String key, BiPredicate<List<Matcher>, String> predicate, List<Matcher> matchers,
            ExternalDataPrefix externalDataPrefix, IExternalFilterEvaluator evaluator,
            IWarningCollector warningCollector) throws HyracksDataException {
        return accept(filterReason(key, predicate, matchers, externalDataPrefix, evaluator, warningCollector));
    }

    /**
     * As {@link #evaluate(String, BiPredicate, List, ExternalDataPrefix, IExternalFilterEvaluator, IWarningCollector)},
     * for a store that says itself whether a key names a file.
     */
    public static boolean evaluate(boolean isFile, String key, BiPredicate<List<Matcher>, String> predicate,
            List<Matcher> matchers, ExternalDataPrefix externalDataPrefix, IExternalFilterEvaluator evaluator,
            IWarningCollector warningCollector) throws HyracksDataException {
        return accept(filterReason(isFile, key, predicate, matchers, externalDataPrefix, evaluator, warningCollector));
    }

    /**
     * @return the first test the key fails, in the order {@link ListingFilterReason#NOT_A_FILE},
     *         {@link ListingFilterReason#INCLUDE_EXCLUDE}, {@link ListingFilterReason#PATH_FILTER}, or null when it
     *         passes them all; the tests after the failing one are not run
     */
    public static ListingFilterReason filterReason(String key, BiPredicate<List<Matcher>, String> predicate,
            List<Matcher> matchers, ExternalDataPrefix externalDataPrefix, IExternalFilterEvaluator evaluator,
            IWarningCollector warningCollector) throws HyracksDataException {
        return filterReason(!key.isEmpty() && !key.endsWith("/"), key, predicate, matchers, externalDataPrefix,
                evaluator, warningCollector);
    }

    /**
     * As {@link #filterReason(String, BiPredicate, List, ExternalDataPrefix, IExternalFilterEvaluator,
     * IWarningCollector)}, for a store that says itself whether a key names a file.
     */
    public static ListingFilterReason filterReason(boolean isFile, String key,
            BiPredicate<List<Matcher>, String> predicate, List<Matcher> matchers, ExternalDataPrefix externalDataPrefix,
            IExternalFilterEvaluator evaluator, IWarningCollector warningCollector) throws HyracksDataException {
        if (!isFile) {
            return ListingFilterReason.NOT_A_FILE;
        }
        if (!predicate.test(matchers, key)) {
            return ListingFilterReason.INCLUDE_EXCLUDE;
        }
        if (!externalDataPrefix.evaluate(key, evaluator, warningCollector)) {
            return ListingFilterReason.PATH_FILTER;
        }
        return null;
    }

    private static boolean accept(ListingFilterReason reason) {
        if (reason == null) {
            return true;
        }
        ExternalListingScope.filtered(reason);
        return false;
    }

    public static String getDefinitionOrPath(Map<String, String> configuration) {
        return configuration.getOrDefault(DEFINITION_FIELD_NAME, configuration.get(KEY_PATH));
    }

    public static String getProtocolContainerPair(Map<String, String> configurations) throws CompilationException {
        String container = configurations.getOrDefault(ExternalDataConstants.CONTAINER_NAME_FIELD_NAME, "");
        String type = configurations.getOrDefault(ExternalDataConstants.KEY_EXTERNAL_SOURCE_TYPE, "");
        String protocol;
        switch (type) {
            case ExternalDataConstants.KEY_ADAPTER_NAME_AWS_S3:
                protocol = S3Constants.HADOOP_S3_PROTOCOL;
                return protocol + "://" + container + "/";
            case ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_BLOB:
            case ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_BLOB_ALIAS:
                protocol = AzureConstants.HADOOP_AZURE_PROTOCOL;
                String blobEndpoint = BlobUtils.getEndpointFromClient(configurations);
                return protocol + "://" + container + "@" + blobEndpoint + "/";
            case ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_DATALAKE:
            case ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_DATALAKE_ALIAS:
                protocol = AzureConstants.HADOOP_AZURE_PROTOCOL;
                String dataLakeEndpoint = DatalakeUtils.getEndpointFromClient(configurations);
                return protocol + "://" + container + "@" + dataLakeEndpoint + "/";
            case ExternalDataConstants.KEY_ADAPTER_NAME_GCS:
                protocol = GCSConstants.HADOOP_GCS_PROTOCOL;
                return protocol + "://" + container + "/";
            case ExternalDataConstants.KEY_ADAPTER_NAME_LOCALFS:
                String path = getDefinitionOrPath(configurations);
                String[] nodePathPair = path.trim().split("://");
                protocol = nodePathPair[0];
                return protocol + "://" + container + "/";
            case ExternalDataConstants.KEY_ADAPTER_NAME_HDFS:
                // Remove trailing slashes as prefixes/paths in hdfs start with a slash (absolute paths)
                return configurations.get(ExternalDataConstants.KEY_HDFS_URL).replaceAll("/+$", "");
            default:
                return "";
        }

    }

    public static void validateType(Map<String, String> properties, ARecordType itemType) throws CompilationException {
        boolean embedValues = validateAndGetBooleanProperty(ExternalDataConstants.KEY_EMBED_FILTER_VALUES,
                properties.get(ExternalDataConstants.KEY_EMBED_FILTER_VALUES));
        if (ExternalDataPrefix.containsComputedFields(properties) && embedValues && !itemType.isOpen()) {
            throw new CompilationException(ErrorCode.COMPILATION_ERROR, "A closed type cannot be used when '"
                    + ExternalDataConstants.KEY_EMBED_FILTER_VALUES + "' is enabled");
        }
    }

    public static String getPathKey(String adapter) {
        String normalizedAdapter = adapter.toUpperCase();
        switch (normalizedAdapter) {
            case ExternalDataConstants.KEY_ADAPTER_NAME_AWS_S3:
            case ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_BLOB:
            case ExternalDataConstants.KEY_ADAPTER_NAME_AZURE_DATALAKE:
            case ExternalDataConstants.KEY_ADAPTER_NAME_GCS:
                return ExternalDataConstants.DEFINITION_FIELD_NAME;
            default:
                return ExternalDataConstants.KEY_PATH;
        }
    }

    public static boolean isGzipCompression(String compression) {
        return ExternalDataConstants.KEY_COMPRESSION_GZIP.equalsIgnoreCase(compression);
    }

    public static boolean getDisableSslVerify(Map<String, String> configuration) throws CompilationException {
        String disableSslVerifyString = configuration.get(DISABLE_SSL_VERIFY_FIELD_NAME);
        return validateAndGetBooleanProperty(DISABLE_SSL_VERIFY_FIELD_NAME, disableSslVerifyString);
    }

    public static boolean validateAndGetBooleanProperty(String propertyKey, String propertyValue)
            throws CompilationException {
        if (propertyValue == null) {
            return false;
        }
        if (!"true".equalsIgnoreCase(propertyValue) && !"false".equalsIgnoreCase(propertyValue)) {
            throw new CompilationException(INVALID_PARAM_VALUE_ALLOWED_VALUE, propertyKey, "true, false");
        }
        return "true".equalsIgnoreCase(propertyValue);
    }

    public static Map<String, String> convertStringArrayParamIntoNumberedParameters(AdmObjectNode withObjectNode,
            SourceLocation sourceLocation) throws CompilationException {
        Map<String, String> properties = new HashMap<>();
        for (Map.Entry<String, IAdmNode> me : withObjectNode.getFields()) {
            String fieldName = me.getKey();
            IAdmNode fieldValue = me.getValue();
            String fieldValueStr;
            switch (fieldValue.getType()) {
                case STRING:
                    fieldValueStr = ((AdmStringNode) fieldValue).get();
                    break;
                case BOOLEAN:
                case BIGINT:
                case DOUBLE:
                    // Must render exactly as LangRecordParseUtil.recordToMap does: callers validate the WITH
                    // clause through that method and then store what this one returns, so any difference
                    // means storing a value that was never validated, or rejecting one that was.
                    fieldValueStr = fieldValue.toString();
                    break;
                case ARRAY:
                    AdmArrayNode arrayNode = (AdmArrayNode) fieldValue;
                    Iterator<IAdmNode> iterator = arrayNode.iterator();
                    int i = 0;
                    while (iterator.hasNext()) {
                        IAdmNode node = iterator.next();
                        if (node.getType() != ATypeTag.STRING) {
                            throw new CompilationException(PROPERTY_INVALID_VALUE_TYPE, fieldName,
                                    ATypeTag.STRING.toString());
                        }
                        properties.put(fieldName + "#" + i++, ((AdmStringNode) node).get());
                    }
                    continue;
                default:
                    throw new CompilationException(PROPERTY_INVALID_VALUE_TYPE, sourceLocation, fieldName,
                            "string, number, boolean or array of strings");
            }
            properties.put(fieldName, fieldValueStr);
        }
        return properties;
    }

    public static ARecordType getExpectedType(String encodedRequestedFields) throws IOException {
        if (ALL_FIELDS_TYPE.getTypeName().equals(encodedRequestedFields)) {
            //By default, return the entire records
            return ALL_FIELDS_TYPE;
        } else if (EMPTY_TYPE.getTypeName().equals(encodedRequestedFields)) {
            //No fields were requested
            return EMPTY_TYPE;
        }
        //A subset of the fields was requested
        Base64.Decoder decoder = Base64.getDecoder();
        byte[] typeBytes = decoder.decode(encodedRequestedFields);
        DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(typeBytes));
        return ExternalDatasetProjectionFiltrationInfo.createTypeField(dataInputStream);
    }

    public static Map<String, FunctionCallInformation> getFunctionCallInformationMap(
            String encodedFunctionCallInformation) throws IOException {
        if (encodedFunctionCallInformation != null && !encodedFunctionCallInformation.isEmpty()) {
            Base64.Decoder decoder = Base64.getDecoder();
            byte[] functionCallInfoMapBytes = decoder.decode(encodedFunctionCallInformation);
            DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(functionCallInfoMapBytes));
            return ExternalDatasetProjectionFiltrationInfo.createFunctionCallInformationMap(dataInputStream);
        }
        return null;
    }
}
