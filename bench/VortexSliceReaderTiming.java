package com.scent.trino.cache;

import io.airlift.slice.Slices;
import io.github.dfa1.vortex.core.model.ColumnName;
import io.github.dfa1.vortex.reader.Chunk;
import io.github.dfa1.vortex.reader.ScanIterator;
import io.github.dfa1.vortex.reader.ScanOptions;
import io.github.dfa1.vortex.reader.VortexReader;
import io.github.dfa1.vortex.reader.array.Array;
import io.github.dfa1.vortex.reader.array.BoolArray;
import io.github.dfa1.vortex.reader.array.DoubleArray;
import io.github.dfa1.vortex.reader.array.MaskedArray;
import io.github.dfa1.vortex.reader.array.LongArray;
import io.github.dfa1.vortex.reader.array.VarBinArray;
import io.github.dfa1.vortex.reader.array.VarBinDictArray;
import io.github.dfa1.vortex.reader.array.VarBinOffsetArray;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.VarcharType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.List;

/**
 * PROTOTYPE adapter: Vortex file -> Trino Pages, for the benchmark slice shape (varchar,
 * bigint, double columns, no nulls). This is the measurement instrument for the open question
 * in todo.md: does the batch-vs-batch read win survive the Chunk -> Block conversion?
 *
 * Design: one Vortex chunk becomes one Page. Every value is copied into fresh JVM Blocks per
 * page — the copy is the honest cost a production adapter must also pay, since Trino pages
 * outlive the chunk's FFM Arena. Dictionary-encoded varbins become Trino DictionaryBlocks
 * (codes + shared dictionary, no per-row string materialization).
 */
public final class VortexSliceReaderTiming {

    // Instrumentation counters (ns); caller resets per pass and reads after.
    public static long segmentNs;   // segmentIfPresent/materialize + toArray copies
    public static long buildNs;     // Trino Block construction (builders, dictionary blocks)

    public static void resetTimers() {
        segmentNs = 0;
        buildNs = 0;
    }

    private VortexSliceReaderTiming() {}

    /** Shared off-heap arena for materialized copies; closed with the JVM process is fine for a
     * benchmark, but the production adapter must close it per source — Allocator.ofShared here
     * for accelerator simplicity, upgraded to per-source Arena when this graduates. */
    private static final java.lang.foreign.SegmentAllocator ALLOCATOR =
            java.lang.foreign.Arena.ofShared();

    static ConnectorPageSource open(Path file, List<String> columnNames, List<String> typeNames) {
        VortexPageSource source = new VortexPageSource(file, columnNames, typeNames);
        try {
            source.start();
            return source;
        }
        catch (IOException e) {
            source.closeQuietly();
            throw new UncheckedIOException(e);
        }
    }

    private static final class VortexPageSource implements ConnectorPageSource {
        private final Path file;
        private final List<ColumnName> columns;
        private final List<String> typeNames;
        private VortexReader reader;
        private ScanIterator chunks;
        private long completedBytes;
        private boolean closed;

        VortexPageSource(Path file, List<String> columnNames, List<String> typeNames) {
            this.file = file;
            this.columns = columnNames.stream().map(ColumnName::of).toList();
            this.typeNames = typeNames;
        }

        void start() throws IOException {
            reader = VortexReader.open(file);
            chunks = reader.scan(ScanOptions.all());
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
            return closed || chunks == null || !chunks.hasNext();
        }

        @Override
        public io.trino.spi.connector.SourcePage getNextSourcePage() {
            if (isFinished()) {
                return null;
            }
            try (Chunk chunk = chunks.next()) {
                completedBytes += reader.fileSize() / Math.max(1, reader.chunkCount());
                return io.trino.spi.connector.SourcePage.create(toPage(chunk));
            }
            catch (RuntimeException e) {
                throw e;
            }
        }

        private Page toPage(Chunk chunk) {
            Block[] blocks = new Block[columns.size()];
            for (int c = 0; c < columns.size(); c++) {
                Array array = chunk.columns().get(columns.get(c)).array();
                blocks[c] = toBlock(array, typeNames.get(c));
            }
            return new Page(blocks);
        }

        private Block maskedBlock(io.github.dfa1.vortex.reader.array.MaskedArray masked, String typeName) {
            int positions = (int) masked.length();
            BoolArray validity = masked.validity();
            Array inner = masked.inner();
            BlockBuilder builder = switch (typeName) {
                case "double" -> DoubleType.DOUBLE.createBlockBuilder(null, positions);
                case "bigint" -> BigintType.BIGINT.createBlockBuilder(null, positions);
                case "varchar" -> VarcharType.VARCHAR.createBlockBuilder(null, positions);
                case "boolean" -> io.trino.spi.type.BooleanType.BOOLEAN.createBlockBuilder(null, positions);
                default -> throw new IllegalArgumentException("Unsupported masked type " + typeName);
            };
            switch (inner) {
                case DoubleArray doubles -> {
                    for (int i = 0; i < positions; i++) {
                        if (validity.getBoolean(i)) {
                            DoubleType.DOUBLE.writeDouble(builder, doubles.getDouble(i));
                        } else {
                            builder.appendNull();
                        }
                    }
                }
                case LongArray longs -> {
                    for (int i = 0; i < positions; i++) {
                        if (validity.getBoolean(i)) {
                            BigintType.BIGINT.writeLong(builder, longs.getLong(i));
                        } else {
                            builder.appendNull();
                        }
                    }
                }
                case io.github.dfa1.vortex.reader.array.BoolArray bools -> {
                    for (int i = 0; i < positions; i++) {
                        if (validity.getBoolean(i)) {
                            io.trino.spi.type.BooleanType.BOOLEAN.writeBoolean(builder, bools.getBoolean(i));
                        } else {
                            builder.appendNull();
                        }
                    }
                }
                case VarBinArray varBin -> {
                    for (int i = 0; i < positions; i++) {
                        if (validity.getBoolean(i)) {
                            VarcharType.VARCHAR.writeSlice(builder, Slices.utf8Slice(varBin.getString(i)));
                        } else {
                            builder.appendNull();
                        }
                    }
                }
                default -> throw new IllegalArgumentException(
                        "Unsupported masked inner: " + inner.getClass().getSimpleName());
            }
            return builder.build();
        }

        private Block toBlock(Array array, String typeName) {
            // Nullability: vortex wraps null-bearing columns in MaskedArray; strip to the
            // inner values and build the Trino Block with a null mask.
            if (array instanceof io.github.dfa1.vortex.reader.array.MaskedArray masked) {
                long t0 = System.nanoTime();
                Block b = maskedBlock(masked, typeName);
                buildNs += System.nanoTime() - t0;
                return b;
            }
            int positions = (int) array.length();
            if (array instanceof VarBinArray varBin && typeName.equals("varchar")) {
                long t0 = System.nanoTime();
                Block b = varcharBlock(varBin, positions);
                buildNs += System.nanoTime() - t0;
                return b;
            }
            if (array instanceof LongArray longs && typeName.equals("bigint")) {
                long t0 = System.nanoTime();
                MemorySegment segment = longs.segmentIfPresent()
                        .orElseGet(() -> longs.materialize(ALLOCATOR));
                long[] values = segment.toArray(java.lang.foreign.ValueLayout.JAVA_LONG);
                segmentNs += System.nanoTime() - t0;
                long t1 = System.nanoTime();
                Block b = new io.trino.spi.block.LongArrayBlock(positions, java.util.Optional.empty(), values);
                buildNs += System.nanoTime() - t1;
                return b;
            }
            if (array instanceof DoubleArray doubles && typeName.equals("double")) {
                long t0 = System.nanoTime();
                MemorySegment segment = doubles.segmentIfPresent()
                        .orElseGet(() -> doubles.materialize(ALLOCATOR));
                double[] values = segment.toArray(java.lang.foreign.ValueLayout.JAVA_DOUBLE);
                segmentNs += System.nanoTime() - t0;
                long t1 = System.nanoTime();
                io.trino.spi.block.BlockBuilder builder = DoubleType.DOUBLE.createBlockBuilder(null, positions);
                for (double value : values) {
                    DoubleType.DOUBLE.writeDouble(builder, value);
                }
                Block b = builder.build();
                buildNs += System.nanoTime() - t1;
                return b;
            }
            throw new IllegalArgumentException(
                    "Unsupported Vortex array/type: " + array.getClass().getSimpleName() + " / " + typeName);
        }

        /**
         * Dictionary-encoded varbin -> Trino DictionaryBlock: one shared dictionary of unique
         * strings plus a code per position. Non-dict varbins fall back to per-value writes.
         */
        private Block varcharBlock(VarBinArray varBin, int positions) {
            if (!(varBin instanceof VarBinDictArray dict)) {
                BlockBuilder builder = VarcharType.VARCHAR.createBlockBuilder(null, positions);
                for (int i = 0; i < positions; i++) {
                    VarcharType.VARCHAR.writeSlice(builder, Slices.utf8Slice(varBin.getString(i)));
                }
                return builder.build();
            }

            VarBinOffsetArray values = dict.values();
            int distinct = (int) values.length();
            byte[][] dictionary = new byte[distinct][];
            for (int v = 0; v < distinct; v++) {
                dictionary[v] = values.getBytes(v);
            }

            // Codes: one bulk segment read by PType width, widened to int[] for DictionaryBlock.
            MemorySegment codes = dict.dictCodesSegs();
            int width = dict.dictCodesPType().byteSize();
            int[] ids = switch (width) {
                case 1 -> widen(codes.toArray(java.lang.foreign.ValueLayout.JAVA_BYTE));
                case 2 -> widen(codes.toArray(java.lang.foreign.ValueLayout.JAVA_SHORT));
                case 4 -> widen(codes.toArray(java.lang.foreign.ValueLayout.JAVA_INT));
                case 8 -> widen(codes.toArray(java.lang.foreign.ValueLayout.JAVA_LONG));
                default -> throw new IllegalStateException("Unsupported dict code width " + width);
            };

            BlockBuilder dictionaryBuilder = VarcharType.VARCHAR.createBlockBuilder(null, distinct);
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

        private static int[] widen(long[] codes) {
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
                if (chunks != null) {
                    chunks.close();
                }
                if (reader != null) {
                    reader.close();
                }
            }
        }
    }
}
