package com.scent.trino.cache;

import com.scent.trino.exceptions.ParquetSchemaMismatchException;
import com.google.common.collect.ImmutableList;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.parquet.AbstractParquetDataSource;
import io.trino.parquet.Column;
import io.trino.parquet.Field;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.ParquetTypeUtils;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.FileMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.metadata.PrunedBlockMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.RowGroupInfo;
import io.trino.parquet.writer.ParquetSchemaConverter;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.io.ColumnIO;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.joda.time.DateTimeZone;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Streams selected Trino columns from a native Parquet slice. */
final class ParquetSliceReader {
    private ParquetSliceReader() {}

    /**
     * Bench-only pushdown variant (branch experiment): identical to {@link #open}, but hands
     * the reader a TupleDomain predicate so row-group/column-index/dictionary pruning can
     * engage. Predicate columns addressed by MESSAGE-SCHEMA POSITION; caller passes
     * (position -> Domain). NOT wired from connector code.
     */
    static ConnectorPageSource openWithPredicate(Path file, List<Integer> channelIndexes,
            List<String> allTypeNames, TypeManager typeManager,
            Map<Integer, io.trino.spi.predicate.Domain> domainsBySchemaPosition)
            throws IOException {
        LocalParquetDataSource dataSource = new LocalParquetDataSource(file);
        AggregatedMemoryContext memoryContext = AggregatedMemoryContext.newSimpleAggregatedMemoryContext();
        try {
            ParquetMetadata metadata = MetadataReader.readFooter(
                    dataSource,
                    ParquetReaderOptions.defaultOptions(),
                    Optional.empty(),
                    Optional.empty());
            FileMetadata fileMetadata = metadata.getFileMetaData();
            MessageType schema = fileMetadata.getSchema();
            MessageColumnIO messageColumnIO = ParquetTypeUtils.getColumnIO(schema, schema);
            List<Column> columns = createColumns(schema, messageColumnIO, channelIndexes, allTypeNames, typeManager);

            var descriptors = ParquetTypeUtils.getDescriptors(schema, schema);
            // Descriptor identity must match trino-parquet's own derivation: derive from the
            // schema fields exactly as trino does (path, primitive type, repetition/definition).
            // Reuse the reader's own descriptor derivation (keys = full path list), so the
            // descriptor identity matches trino-parquet's machinery exactly.
            java.util.Map<java.util.List<String>, ColumnDescriptor> byPath = descriptors;
            java.util.List<java.util.List<String>> paths = new ArrayList<>(byPath.keySet());
            paths.sort(java.util.Comparator.comparingInt(List::size));
            java.util.Map<Integer, ColumnDescriptor> byPosition = new java.util.HashMap<>();
            int fieldIndex = 0;
            for (var path : paths) {
                if (path.size() == 1) {
                    byPosition.put(fieldIndex, byPath.get(path));
                    fieldIndex++;
                }
            }
            java.util.Map<ColumnDescriptor, io.trino.spi.predicate.Domain> byDescriptor = new java.util.HashMap<>();
            for (var entry : domainsBySchemaPosition.entrySet()) {
                byDescriptor.put(byPosition.get(entry.getKey()), entry.getValue());
            }
            TupleDomain<ColumnDescriptor> domain = TupleDomain.withColumnDomains(byDescriptor);
            TupleDomainParquetPredicate predicate = io.trino.parquet.predicate.PredicateUtils.buildPredicate(
                    schema, domain, descriptors, DateTimeZone.UTC);

            ImmutableList.Builder<RowGroupInfo> rowGroups = ImmutableList.builder();
            long rowOffset = 0;
            for (BlockMetadata block : metadata.getBlocks()) {
                PrunedBlockMetadata pruned = PrunedBlockMetadata.createPrunedColumnsMetadata(
                        block, dataSource.getId(), descriptors);
                boolean keep = io.trino.parquet.predicate.PredicateUtils.predicateMatches(
                        predicate, pruned, dataSource, descriptors, domain,
                        Optional.empty(), Optional.empty(), DateTimeZone.UTC, 0, Optional.empty());
                rowOffset += block.rowCount();
                if (keep) {
                    rowGroups.add(new RowGroupInfo(pruned, rowOffset - block.rowCount(), Optional.empty()));
                }
            }

            ParquetReader reader = new ParquetReader(
                    Optional.ofNullable(fileMetadata.getCreatedBy()),
                    columns,
                    false,
                    rowGroups.build(),
                    dataSource,
                    DateTimeZone.UTC,
                    memoryContext,
                    ParquetReaderOptions.defaultOptions(),
                    exception -> exception instanceof RuntimeException runtimeException
                            ? runtimeException
                            : new RuntimeException(exception),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty());
            return new ParquetSlicePageSource(reader, dataSource, memoryContext);
        }
        catch (IOException | RuntimeException | Error e) {
            try {
                dataSource.close();
            }
            catch (IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            memoryContext.close();
            throw e;
        }
    }

    static ConnectorPageSource open(Path file, List<Integer> channelIndexes, List<String> allTypeNames, TypeManager typeManager)
            throws IOException {
        LocalParquetDataSource dataSource = new LocalParquetDataSource(file);
        AggregatedMemoryContext memoryContext = AggregatedMemoryContext.newSimpleAggregatedMemoryContext();
        try {
            ParquetMetadata metadata = MetadataReader.readFooter(
                    dataSource,
                    ParquetReaderOptions.defaultOptions(),
                    Optional.empty(),
                    Optional.empty());
            FileMetadata fileMetadata = metadata.getFileMetaData();
            MessageType schema = fileMetadata.getSchema();
            MessageColumnIO messageColumnIO = ParquetTypeUtils.getColumnIO(schema, schema);
            List<Column> columns = createColumns(schema, messageColumnIO, channelIndexes, allTypeNames, typeManager);

            var descriptors = ParquetTypeUtils.getDescriptors(schema, schema);
            ImmutableList.Builder<RowGroupInfo> rowGroups = ImmutableList.builder();
            long rowOffset = 0;
            for (BlockMetadata block : metadata.getBlocks()) {
                PrunedBlockMetadata pruned = PrunedBlockMetadata.createPrunedColumnsMetadata(
                        block, dataSource.getId(), descriptors);
                rowGroups.add(new RowGroupInfo(pruned, rowOffset, Optional.empty()));
                rowOffset += block.rowCount();
            }

            ParquetReader reader = new ParquetReader(
                    Optional.ofNullable(fileMetadata.getCreatedBy()),
                    columns,
                    false,
                    rowGroups.build(),
                    dataSource,
                    DateTimeZone.UTC,
                    memoryContext,
                    ParquetReaderOptions.defaultOptions(),
                    exception -> exception instanceof RuntimeException runtimeException
                            ? runtimeException
                            : new RuntimeException(exception),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty());
            return new ParquetSlicePageSource(reader, dataSource, memoryContext);
        }
        catch (IOException | RuntimeException | Error e) {
            try {
                dataSource.close();
            }
            catch (IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            memoryContext.close();
            throw e;
        }
    }


    private static Type parquetType(Type type) {
        return type.getBaseName().equals("json") ? VarcharType.VARCHAR : type;
    }

    private static List<Column> createColumns(
            MessageType schema,
            MessageColumnIO messageColumnIO,
            List<Integer> channelIndexes,
            List<String> allTypeNames,
            TypeManager typeManager)
            throws IOException {
        List<org.apache.parquet.schema.Type> schemaFields = schema.getFields();
        List<Column> columns = new ArrayList<>(channelIndexes.size());
        for (int channelIndex : channelIndexes) {
            if (channelIndex < 0 || channelIndex >= schemaFields.size()) {
                throw new IllegalArgumentException("Cached channel index is outside the Parquet schema: " + channelIndex);
            }
            org.apache.parquet.schema.Type schemaField = schemaFields.get(channelIndex);
            String fieldName = schemaField.getName();
            if (channelIndex >= allTypeNames.size() || allTypeNames.get(channelIndex) == null) {
                throw new IllegalArgumentException("Trino type metadata is missing for cached channel " + channelIndex);
            }
            String typeName = allTypeNames.get(channelIndex);
            Type type = parquetType(typeManager.fromSqlType(typeName));
            MessageType expectedSchema = new ParquetSchemaConverter(List.of(type), List.of(fieldName), false, false).getMessageType();
            if (!matchesParquetType(expectedSchema.getType(0), schemaField)) {
                throw new ParquetSchemaMismatchException("Stored Trino type " + typeName + " does not match Parquet field " + fieldName +
                        " (expected " + expectedSchema.getType(0) + ", found " + schemaField + ")");
            }
            ColumnIO columnIO = ParquetTypeUtils.lookupColumnByName(messageColumnIO, fieldName);
            Field field = ParquetTypeUtils.constructField(type, columnIO)
                    .orElseThrow(() -> new IllegalArgumentException("Unsupported Parquet field: " + fieldName));
            columns.add(new Column(fieldName, field));
        }
        return columns;
    }

    private static boolean matchesParquetType(org.apache.parquet.schema.Type expected, org.apache.parquet.schema.Type actual) {
        if (!expected.getName().equalsIgnoreCase(actual.getName()) || expected.isPrimitive() != actual.isPrimitive()) {
            return false;
        }
        if (expected.isPrimitive()) {
            PrimitiveType expectedPrimitive = expected.asPrimitiveType();
            PrimitiveType actualPrimitive = actual.asPrimitiveType();
            return expectedPrimitive.getPrimitiveTypeName() == actualPrimitive.getPrimitiveTypeName() &&
                    Objects.equals(expectedPrimitive.getLogicalTypeAnnotation(), actualPrimitive.getLogicalTypeAnnotation()) &&
                    (expectedPrimitive.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY ||
                            expectedPrimitive.getTypeLength() == actualPrimitive.getTypeLength());
        }

        GroupType expectedGroup = expected.asGroupType();
        GroupType actualGroup = actual.asGroupType();
        if (!Objects.equals(expectedGroup.getLogicalTypeAnnotation(), actualGroup.getLogicalTypeAnnotation()) ||
                expectedGroup.getFieldCount() != actualGroup.getFieldCount()) {
            return false;
        }
        for (int field = 0; field < expectedGroup.getFieldCount(); field++) {
            if (!matchesParquetType(expectedGroup.getType(field), actualGroup.getType(field))) {
                return false;
            }
        }
        return true;
    }

    private static final class LocalParquetDataSource extends AbstractParquetDataSource {
        private final FileChannel channel;

        private LocalParquetDataSource(Path file) throws IOException {
            super(new ParquetDataSourceId(file.toString()), java.nio.file.Files.size(file), ParquetReaderOptions.defaultOptions());
            channel = FileChannel.open(file, StandardOpenOption.READ);
        }

        @Override
        protected void readInternal(long position, byte[] buffer, int bufferOffset, int length) throws IOException {
            ByteBuffer target = ByteBuffer.wrap(buffer, bufferOffset, length);
            long currentPosition = position;
            while (target.hasRemaining()) {
                int bytesRead = channel.read(target, currentPosition);
                if (bytesRead < 0) {
                    throw new EOFException("Unexpected end of Parquet file at offset " + currentPosition);
                }
                if (bytesRead == 0) {
                    continue;
                }
                currentPosition += bytesRead;
            }
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }
}
