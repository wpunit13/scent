package com.scent.trino.cache;

import io.airlift.slice.Slices;
import io.github.dfa1.vortex.core.model.ColumnName;
import io.github.dfa1.vortex.core.model.PType;
import io.github.dfa1.vortex.reader.Chunk;
import io.github.dfa1.vortex.reader.VortexReader;
import io.github.dfa1.vortex.reader.array.Array;
import io.github.dfa1.vortex.reader.array.DoubleArray;
import io.github.dfa1.vortex.reader.array.LongArray;
import io.github.dfa1.vortex.reader.array.VarBinArray;
import io.github.dfa1.vortex.reader.array.VarBinDictArray;
import io.github.dfa1.vortex.reader.array.VarBinOffsetArray;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.VarcharType;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Path;
import java.util.List;

/**
 * ADAPTER v3 (experiment): zero-copy-lifetime architecture using the PUBLIC random-access API
 * instead of the streaming scan. The reader is held open for the life of the source; each page
 * materializes one chunk via VortexReader.decodeChunk (a self-contained Chunk whose docs
 * guarantee validity while the reader stays open). Per column, backing segments come from
 * materialize() — mmap-backed for Flat/dict-layout columns (documented no-copy), chunk-arena
 * copies for lazily decoded ones.
 *
 * Purpose: answer whether the v2 residual was scan-lifecycle overhead; compares against the
 * scan-based v2 and the production Parquet path.
 */
public final class VortexSliceReaderV3 {
    private VortexSliceReaderV3() {}

    static ConnectorPageSource open(Path file, List<String> columnNames, List<String> typeNames) throws IOException {
        if (columnNames.size() != typeNames.size()) {
            throw new IllegalArgumentException("column/type name count mismatch");
        }
        Source source = new Source(file, columnNames.stream().map(ColumnName::of).toList(), typeNames);
        try {
            source.start();
            return source;
        }
        catch (IOException e) {
            source.closeQuietly();
            throw e;
        }
    }

    private static final class Source implements ConnectorPageSource {
        private final Path file;
        private final List<ColumnName> columns;
        private final List<String> typeNames;
        private final Arena allocator = Arena.ofShared();
        private VortexReader reader;
        private int chunkCount;
        private int next;
        private long completedBytes;
        private boolean closed;

        Source(Path file, List<ColumnName> columns, List<String> typeNames) {
            this.file = file;
            this.columns = columns;
            this.typeNames = typeNames;
        }

        void start() throws IOException {
            reader = VortexReader.open(file);
            chunkCount = reader.chunkCount();
        }

        private List<ColumnName> readColumns() {
            return columns;
        }

        void closeQuietly() {
            try {
                close();
            }
            catch (IOException ignored) {
            }
        }

        @Override
        public long getCompletedBytes() {
            return completedBytes;
        }

        @Override
        public long getReadTimeNanos() {
            return 0;
        }

        @Override
        public boolean isFinished() {
            return closed || next >= chunkCount;
        }

        @Override
        public SourcePage getNextSourcePage() {
            if (isFinished()) {
                return null;
            }
            int index = next++;
            // Self-contained chunk: valid until closed while the reader stays open.
            try (Chunk chunk = reader.decodeChunk(index, readColumns())) {
                completedBytes += reader.fileSize() / Math.max(1, chunkCount);
                Block[] blocks = new Block[columns.size()];
                for (int c = 0; c < columns.size(); c++) {
                    Array array = chunk.columns().get(columns.get(c)).array();
                    blocks[c] = toBlock(array, typeNames.get(c));
                }
                return SourcePage.create(new Page(blocks));
            }
        }

        private Block toBlock(Array array, String typeName) {
            int positions = (int) array.length();
            if (array instanceof VarBinArray varBin && typeName.equals("varchar")) {
                return varcharBlock(varBin, positions);
            }
            if (array instanceof LongArray longs && typeName.equals("bigint")) {
                if (longs.segmentIfPresent().isPresent()) {
                    return longBlock(longs.segmentIfPresent().get(), positions);
                }
                return longBlock(longs.materialize(allocator), positions);
            }
            if (array instanceof DoubleArray doubles && typeName.equals("double")) {
                MemorySegment segment = doubles.segmentIfPresent()
                        .orElseGet(() -> doubles.materialize(allocator));
                return doubleBlock(segment, positions);
            }
            throw new IllegalArgumentException(
                    "Unsupported Vortex array/type: " + array.getClass().getSimpleName() + " / " + typeName);
        }

        private Block longBlock(MemorySegment segment, int positions) {
            long[] values = segment.toArray(ValueLayout.JAVA_LONG);
            return new LongArrayBlock(positions, java.util.Optional.empty(), values);
        }

        private Block doubleBlock(MemorySegment segment, int positions) {
            BlockBuilder builder = DoubleType.DOUBLE.createBlockBuilder(null, positions);
            for (int i = 0; i < positions; i++) {
                DoubleType.DOUBLE.writeDouble(builder, segment.getAtIndex(ValueLayout.JAVA_DOUBLE, i));
            }
            return builder.build();
        }

        private Block varcharBlock(VarBinArray varBin, int positions) {
            if (!(varBin instanceof VarBinDictArray dict)) {
                BlockBuilder builder = VarcharType.VARCHAR.createBlockBuilder(null, positions);
                for (int i = 0; i < positions; i++) {
                    VarcharType.VARCHAR.writeSlice(builder, Slices.utf8Slice(varBin.getString(i)));
                }
                return builder.build();
            }

            VarBinOffsetArray values = dict.values();
            byte[][] dictionary = new byte[(int) values.length()][];
            for (int v = 0; v < dictionary.length; v++) {
                dictionary[v] = values.getBytes(v);
            }

            MemorySegment codes = dict.dictCodesSegs();
            int width = dict.dictCodesPType().byteSize();
            int[] ids = switch (width) {
                case 1 -> widen(codes.toArray(ValueLayout.JAVA_BYTE));
                case 2 -> widen(codes.toArray(ValueLayout.JAVA_SHORT));
                case 4 -> widen(codes.toArray(ValueLayout.JAVA_INT));
                case 8 -> widenLongs(codes.toArray(ValueLayout.JAVA_LONG));
                default -> throw new IllegalStateException("Unsupported dict code width " + width);
            };

            BlockBuilder dictionaryBuilder = VarcharType.VARCHAR.createBlockBuilder(null, dictionary.length);
            for (byte[] value : dictionary) {
                VarcharType.VARCHAR.writeSlice(dictionaryBuilder, Slices.wrappedBuffer(value));
            }
            return DictionaryBlock.create(positions, dictionaryBuilder.build(), ids);
        }

        private static int[] widen(byte[] codes) {
            int[] ids = new int[codes.length];
            for (int i = 0; i < codes.length; i++) {
                ids[i] = codes[i] & 0xFF;
            }
            return ids;
        }

        private static int[] widen(short[] codes) {
            int[] ids = new int[codes.length];
            for (int i = 0; i < codes.length; i++) {
                ids[i] = codes[i] & 0xFFFF;
            }
            return ids;
        }

        private static int[] widen(int[] codes) {
            return codes;
        }

        private static int[] widenLongs(long[] codes) {
            int[] ids = new int[codes.length];
            for (int i = 0; i < codes.length; i++) {
                ids[i] = (int) codes[i];
            }
            return ids;
        }

        @Override
        public void close() throws IOException {
            if (!closed) {
                closed = true;
                if (reader != null) {
                    reader.close();
                }
                allocator.close();
            }
        }
    }
}
