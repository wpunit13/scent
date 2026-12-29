package com.scent.trino.cache;

import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.spi.predicate.TupleDomain.withColumnDomains;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CachingPageSourceProviderTest {

    /** Records what the delegate was asked for; serves pages per the requested column list. */
    private static final class RecordingDelegate implements ConnectorPageSourceProvider {
        ConnectorSplit lastSplit;
        ConnectorTableHandle lastTable;
        List<ColumnHandle> lastColumns;
        DynamicFilter lastDynamicFilter;
        ConnectorPageSource lastSource;
        List<Page> pagesToServe = List.of();
        final AtomicInteger callCount = new AtomicInteger();

        @Override
        public ConnectorPageSource createPageSource(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorSplit split,
                ConnectorTableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter) {
            callCount.incrementAndGet();
            lastSplit = split;
            lastTable = table;
            lastColumns = List.copyOf(columns);
            lastDynamicFilter = dynamicFilter;
            ConnectorPageSource source = new FixedPageSource(pagesToServe);
            lastSource = source;
            return source;
        }
    }

    private final ColumnHandle columnA = new ColumnHandle() {};
    private final ColumnHandle columnB = new ColumnHandle() {};
    private final RecordingDelegate delegate = new RecordingDelegate();
    private final FileSliceStore store = new FileSliceStore(1024 * 1024, null, null, Map.of());
    private final CachingPageSourceProvider provider = new CachingPageSourceProvider(delegate, store);

    private static DynamicFilter markerDynamicFilter() {
        return (DynamicFilter) Proxy.newProxyInstance(
                DynamicFilter.class.getClassLoader(),
                new Class<?>[] {DynamicFilter.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "isComplete" -> true;
                    case "isAwaitable" -> false;
                    case "isBlocked" -> DynamicFilter.NOT_BLOCKED;
                    case "toString" -> "marker-dynamic-filter";
                    case "equals" -> proxy == args[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    default -> null;
                });
    }

    private static FileSliceStore.WriteSession beginAcquired(
            FileSliceStore diskStore,
            CacheKey key,
            List<String> names,
            List<String> types) throws IOException {
        FileSliceStore.WriteClaim claim = diskStore.beginWrite(key, names, types);
        return assertInstanceOf(FileSliceStore.WriteClaim.Acquired.class, claim).session();
    }

    private static Path lockFor(FileSliceStore diskStore, CacheKey key) {
        return diskStore.fileFor(key).resolveSibling(key.getVersion() + ".populate.lock");
    }

    private static Block byteBlock(int value) {
        return new ByteArrayBlock(1, Optional.empty(), new byte[] {(byte) value});
    }

    private static TypeManager bigintTypeManager() {
        return (TypeManager) java.lang.reflect.Proxy.newProxyInstance(
                TypeManager.class.getClassLoader(),
                new Class<?>[] {TypeManager.class},
                (proxy, method, arguments) -> method.getName().equals("fromSqlType") ? BigintType.BIGINT : null);
    }

    private static Page bigintPage(long... values) {
        Block[] blocks = new Block[values.length];
        for (int channel = 0; channel < values.length; channel++) {
            BlockBuilder builder = BigintType.BIGINT.createBlockBuilder(null, 1);
            BigintType.BIGINT.writeLong(builder, values[channel]);
            blocks[channel] = builder.build();
        }
        return new Page(1, blocks);
    }

    private static Page mixedPage(long number, String text) {
        BlockBuilder numberBlock = BigintType.BIGINT.createBlockBuilder(null, 1);
        BigintType.BIGINT.writeLong(numberBlock, number);
        BlockBuilder textBlock = VarcharType.VARCHAR.createBlockBuilder(null, 1);
        VarcharType.VARCHAR.writeSlice(textBlock, Slices.utf8Slice(text));
        return new Page(numberBlock.build(), textBlock.build());
    }

    private CachingSplit typedSplit() {
        return new CachingSplit(
                sliceKey(),
                Map.of("a", columnA, "b", columnB),
                Map.of("a", "bigint", "b", "bigint"),
                new ConnectorSplit() {},
                new ConnectorTableHandle() {});
    }

    private CachingSplit split() {
        return new CachingSplit(
                sliceKey(),
                Map.of("a", columnA, "b", columnB), // cached layout: [columnA, columnB] (sorted)
                Map.of(),
                new ConnectorSplit() {},
                new ConnectorTableHandle() {});
    }

    private CacheKey sliceKey() {
        return CacheKey.of(
                new SchemaTableName("schema", "table"),
                withColumnDomains(Map.of("a", Domain.singleValue(BigintType.BIGINT, 1L))));
    }

    private static List<Page> drain(ConnectorPageSource source) throws IOException {
        List<Page> pages = new ArrayList<>();
        try {
            while (!source.isFinished()) {
                SourcePage page = source.getNextSourcePage();
                if (page != null) {
                    pages.add(page.getPage());
                }
            }
        }
        finally {
            // Mimic the engine lifecycle: the source is always closed
            source.close();
        }
        return pages;
    }

    private static List<Path> leftoverArtifacts(Path directory) throws IOException {
        if (Files.notExists(directory)) {
            return List.of();
        }
        try (var paths = Files.walk(directory)) {
            return paths
                    .filter(Files::isRegularFile)
                    .filter(path -> {
                        String name = path.getFileName().toString();
                        return name.endsWith(".populate.lock")
                                || name.endsWith(".parquet.tmp")
                                || name.endsWith(".new");
                    })
                    .toList();
        }
    }

    @Test
    void missPassesThroughWithCallerColumnsAndFilterWhenDiskCachingIsDisabled() throws IOException {
        Block rawB = byteBlock(2);
        delegate.pagesToServe = List.of(new Page(rawB));
        CachingSplit split = split();
        DynamicFilter callerFilter = markerDynamicFilter();

        ConnectorPageSource source = provider.createPageSource(
                null, null, split, new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnB), callerFilter);

        // Disabled store returns WriteClaim.Unavailable, so the delegate keeps caller's columns & filter.
        assertSame(split.getDelegateSplit(), delegate.lastSplit);
        assertSame(split.getDelegateTableHandle(), delegate.lastTable);
        assertEquals(List.of(columnB), delegate.lastColumns);
        assertSame(callerFilter, delegate.lastDynamicFilter);
        assertSame(delegate.lastSource, source);

        List<Page> emitted = drain(source);
        assertEquals(1, emitted.size());
        assertSame(rawB, emitted.get(0).getBlock(0));
        assertFalse(store.isEnabled());
    }

    @Test
    void completedPopulateWritesParquetUsingSplitColumnTypes(@TempDir Path cacheDirectory) throws IOException {
        List<String> resolvedTypeNames = new ArrayList<>();
        TypeManager typeManager = (TypeManager) java.lang.reflect.Proxy.newProxyInstance(
                TypeManager.class.getClassLoader(),
                new Class<?>[] {TypeManager.class},
                (proxy, method, arguments) -> {
                    if (!method.getName().equals("fromSqlType")) {
                        return null;
                    }
                    String typeName = (String) arguments[0];
                    resolvedTypeNames.add(typeName);
                    return switch (typeName) {
                        case "bigint" -> BigintType.BIGINT;
                        case "varchar" -> VarcharType.VARCHAR;
                        default -> throw new IllegalArgumentException("Unexpected type: " + typeName);
                    };
                });
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, typeManager, cacheDirectory, Map.of());
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);
        delegate.pagesToServe = List.of(mixedPage(42, "cached text"));
        CachingSplit split = new CachingSplit(
                CacheKey.of(new SchemaTableName("schema", "table"), withColumnDomains(Map.of("a", Domain.singleValue(BigintType.BIGINT, 1L)))),
                Map.of("a", columnA, "b", columnB),
                Map.of("b", "varchar", "a", "bigint"),
                new ConnectorSplit() {},
                new ConnectorTableHandle() {});

        ConnectorPageSource source = diskProvider.createPageSource(
                null, null, split, new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnA), DynamicFilter.EMPTY);
        List<Page> emitted = drain(source);
        assertEquals(1, emitted.size());
        assertEquals(42, BigintType.BIGINT.getLong(emitted.get(0).getBlock(0), 0));

        assertTrue(Files.size(diskStore.fileFor(split.getCacheKey())) > 0);
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty());
        List<Page> cached = drain(diskStore.openRead(
                split.getCacheKey(), List.of(0, 1), split.cachedChannelTypes()).orElseThrow());
        assertEquals(1, cached.size());
        assertEquals(42, BigintType.BIGINT.getLong(cached.get(0).getBlock(0), 0));
        assertEquals("cached text", VarcharType.VARCHAR.getSlice(cached.get(0).getBlock(1), 0).toStringUtf8());
        assertEquals(List.of("bigint", "varchar", "bigint", "varchar"), resolvedTypeNames);
    }

    @Test
    void populateStreamsRawPagesAndPublishesOnlyAfterDelegateFinishes(@TempDir Path cacheDirectory) throws IOException {
        delegate.pagesToServe = List.of(bigintPage(10, 20), bigintPage(11, 21));
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);
        CachingSplit split = typedSplit();
        ConnectorPageSource source = diskProvider.createPageSource(
                null, null, split, new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnB), DynamicFilter.EMPTY);

        SourcePage first = source.getNextSourcePage();
        assertEquals(20, BigintType.BIGINT.getLong(first.getPage().getBlock(0), 0));
        assertFalse(Files.exists(diskStore.fileFor(split.getCacheKey())), "temporary output is not visible as a slice");
        assertTrue(Files.exists(lockFor(diskStore, split.getCacheKey())), "lock must stay held while populating");

        SourcePage second = source.getNextSourcePage();
        assertEquals(21, BigintType.BIGINT.getLong(second.getPage().getBlock(0), 0));
        assertTrue(source.isFinished());
        assertTrue(Files.exists(diskStore.fileFor(split.getCacheKey())));
        source.close();
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty());

        List<Page> cached = drain(diskStore.openRead(split.getCacheKey(), List.of(0, 1), split.cachedChannelTypes()).orElseThrow());
        assertEquals(2, cached.size());
        assertEquals(10, BigintType.BIGINT.getLong(cached.get(0).getBlock(0), 0));
        assertEquals(20, BigintType.BIGINT.getLong(cached.get(0).getBlock(1), 0));
        assertEquals(11, BigintType.BIGINT.getLong(cached.get(1).getBlock(0), 0));
        assertEquals(21, BigintType.BIGINT.getLong(cached.get(1).getBlock(1), 0));
    }

    @Test
    void concurrentColdMissWinnerPopulatesWhileLoserFallsBackWithCallerColumnsAndFilter(@TempDir Path cacheDirectory) throws Exception {
        CountDownLatch winnerEnteredDelegate = new CountDownLatch(1);
        CountDownLatch releaseWinner = new CountDownLatch(1);
        List<List<ColumnHandle>> recordedColumns = new CopyOnWriteArrayList<>();
        List<DynamicFilter> recordedFilters = new CopyOnWriteArrayList<>();
        DynamicFilter loserFilter = markerDynamicFilter();

        ConnectorPageSourceProvider coordinatedDelegate = new ConnectorPageSourceProvider() {
            @Override
            public ConnectorPageSource createPageSource(
                    ConnectorTransactionHandle tx,
                    ConnectorSession session,
                    ConnectorSplit split,
                    ConnectorTableHandle table,
                    Optional<ConnectorTableCredentials> creds,
                    List<ColumnHandle> columns,
                    DynamicFilter df) {
                recordedColumns.add(List.copyOf(columns));
                recordedFilters.add(df);
                if (columns.size() == 2) {
                    // Winner: full raw slice read
                    winnerEnteredDelegate.countDown();
                    try {
                        assertTrue(releaseWinner.await(5, TimeUnit.SECONDS), "winner timed out waiting to be released");
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    return new FixedPageSource(List.of(bigintPage(10, 20)));
                }
                // Loser: caller-projected uncached read
                return new FixedPageSource(List.of(bigintPage(20)));
            }
        };

        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(coordinatedDelegate, diskStore);
        CachingSplit split = typedSplit();

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<List<Page>> winnerFuture = pool.submit(() -> drain(diskProvider.createPageSource(
                    null, null, split, new ConnectorTableHandle() {},
                    Optional.empty(), List.of(columnA), DynamicFilter.EMPTY)));

            assertTrue(winnerEnteredDelegate.await(5, TimeUnit.SECONDS), "winner must acquire lock and enter delegate");

            // Loser runs while winner holds the lock: must not block and must keep its columns & filter.
            List<Page> loserPages = drain(diskProvider.createPageSource(
                    null, null, split, new ConnectorTableHandle() {},
                    Optional.empty(), List.of(columnB), loserFilter));
            assertEquals(1, loserPages.size());
            assertEquals(20L, BigintType.BIGINT.getLong(loserPages.get(0).getBlock(0), 0));
            assertFalse(Files.exists(diskStore.fileFor(sliceKey())), "loser must not publish to cache");

            releaseWinner.countDown();
            List<Page> winnerPages = winnerFuture.get(5, TimeUnit.SECONDS);
            assertEquals(1, winnerPages.size());
            assertEquals(10L, BigintType.BIGINT.getLong(winnerPages.get(0).getBlock(0), 0));
        }

        assertEquals(2, recordedColumns.size());
        assertEquals(List.of(columnA, columnB), recordedColumns.get(0));
        assertSame(DynamicFilter.EMPTY, recordedFilters.get(0));
        assertEquals(List.of(columnB), recordedColumns.get(1));
        assertSame(loserFilter, recordedFilters.get(1));
        assertTrue(Files.exists(diskStore.fileFor(sliceKey())));
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty());

        // Subsequent query must hit the published slice without calling the delegate again.
        List<Page> hitPages = drain(diskProvider.createPageSource(
                null, null, split, new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnB), DynamicFilter.EMPTY));
        assertEquals(20L, BigintType.BIGINT.getLong(hitPages.get(0).getBlock(0), 0));
        assertEquals(2, recordedColumns.size(), "cache hit must not call delegate");
    }

    @Test
    void alreadyCachedLockRaceReturnsCacheHitWithoutCallingDelegate(@TempDir Path cacheDirectory) throws IOException {
        FileSliceStore setupStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        try (FileSliceStore.WriteSession session = beginAcquired(
                setupStore, sliceKey(), List.of("a", "b"), List.of("bigint", "bigint"))) {
            session.write(bigintPage(42, 99));
            session.complete();
        }

        // Fail the first openRead() call to simulate missing right before the winner publishes,
        // then succeed on the post-AlreadyCached racedHit openRead().
        AtomicInteger typeLookups = new AtomicInteger();
        TypeManager flakyOnceTypeManager = (TypeManager) Proxy.newProxyInstance(
                TypeManager.class.getClassLoader(),
                new Class<?>[] {TypeManager.class},
                (proxy, method, args) -> {
                    if (!method.getName().equals("fromSqlType")) {
                        return null;
                    }
                    if (typeLookups.incrementAndGet() == 1) {
                        throw new RuntimeException("simulated transient read miss");
                    }
                    return BigintType.BIGINT;
                });
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, flakyOnceTypeManager, cacheDirectory, Map.of());
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);

        List<Page> pages = drain(diskProvider.createPageSource(
                null, null, typedSplit(), new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnA), DynamicFilter.EMPTY));

        assertEquals(1, pages.size());
        assertEquals(42L, BigintType.BIGINT.getLong(pages.get(0).getBlock(0), 0));
        assertEquals(0, delegate.callCount.get(), "AlreadyCached race must serve from cache without hitting delegate");
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty());
    }

    @Test
    void alreadyCachedRaceThatStillMissesFallsBackToDelegate(@TempDir Path cacheDirectory) throws IOException {
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        Path target = diskStore.fileFor(sliceKey());
        Files.createDirectories(target.getParent());
        Files.writeString(target, "not a valid parquet file");

        delegate.pagesToServe = List.of(bigintPage(77));
        DynamicFilter callerFilter = markerDynamicFilter();
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);

        List<Page> pages = drain(diskProvider.createPageSource(
                null, null, typedSplit(), new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnB), callerFilter));

        assertEquals(1, pages.size());
        assertEquals(77L, BigintType.BIGINT.getLong(pages.get(0).getBlock(0), 0));
        assertEquals(1, delegate.callCount.get());
        assertEquals(List.of(columnB), delegate.lastColumns);
        assertSame(callerFilter, delegate.lastDynamicFilter);
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty());
    }

    @Test
    void delegateFailureDuringCreateAbortsAndReleasesLock(@TempDir Path cacheDirectory) throws IOException {
        AtomicInteger attempts = new AtomicInteger();
        ConnectorPageSourceProvider failOnce = new ConnectorPageSourceProvider() {
            @Override
            public ConnectorPageSource createPageSource(
                    ConnectorTransactionHandle tx,
                    ConnectorSession session,
                    ConnectorSplit split,
                    ConnectorTableHandle table,
                    Optional<ConnectorTableCredentials> creds,
                    List<ColumnHandle> columns,
                    DynamicFilter df) {
                if (attempts.incrementAndGet() == 1) {
                    throw new RuntimeException("db unavailable");
                }
                return new FixedPageSource(List.of(bigintPage(5, 6)));
            }
        };

        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(failOnce, diskStore);

        assertThrows(RuntimeException.class, () -> diskProvider.createPageSource(
                null, null, typedSplit(), new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnA), DynamicFilter.EMPTY));
        assertFalse(Files.exists(diskStore.fileFor(sliceKey())));
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty(), "lock and temp must be cleaned up immediately on create failure");

        // Next query must be able to claim the lock and populate cleanly.
        List<Page> pages = drain(diskProvider.createPageSource(
                null, null, typedSplit(), new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnA), DynamicFilter.EMPTY));
        assertEquals(5L, BigintType.BIGINT.getLong(pages.get(0).getBlock(0), 0));
        assertTrue(Files.exists(diskStore.fileFor(sliceKey())));
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty());
    }

    @Test
    void delegateFailureMidReadAbortsAndReleasesLock(@TempDir Path cacheDirectory) throws IOException {
        ConnectorPageSource failingSource = new ConnectorPageSource() {
            private int step;

            @Override
            public SourcePage getNextSourcePage() {
                if (step++ == 0) {
                    return SourcePage.create(bigintPage(1, 2));
                }
                throw new RuntimeException("db crashed mid-read");
            }

            @Override
            public long getCompletedBytes() {
                return 0;
            }

            @Override
            public long getReadTimeNanos() {
                return 0;
            }

            @Override
            public boolean isFinished() {
                return false;
            }

            @Override
            public void close() {}
        };

        ConnectorPageSourceProvider failingDelegate = new ConnectorPageSourceProvider() {
            @Override
            public ConnectorPageSource createPageSource(
                    ConnectorTransactionHandle tx,
                    ConnectorSession session,
                    ConnectorSplit split,
                    ConnectorTableHandle table,
                    Optional<ConnectorTableCredentials> creds,
                    List<ColumnHandle> columns,
                    DynamicFilter df) {
                return failingSource;
            }
        };

        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(failingDelegate, diskStore);

        ConnectorPageSource source = diskProvider.createPageSource(
                null, null, typedSplit(), new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnA), DynamicFilter.EMPTY);
        assertEquals(1L, BigintType.BIGINT.getLong(source.getNextSourcePage().getPage().getBlock(0), 0));
        assertThrows(RuntimeException.class, source::getNextSourcePage);
        source.close();

        assertFalse(Files.exists(diskStore.fileFor(sliceKey())), "partial slice must never be published");
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty(), "lock and temp must be cleaned up immediately on mid-read failure");
    }

    @Test
    void beginWriteIOExceptionFallsBackToDelegateWithCallerColumnsAndFilter(@TempDir Path tempDir) throws IOException {
        // Point cache root at a regular file so Files.createDirectories throws IOException.
        Path notADirectory = tempDir.resolve("regular-file");
        Files.writeString(notADirectory, "block directory creation");
        FileSliceStore brokenStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), notADirectory, Map.of());
        CachingPageSourceProvider brokenProvider = new CachingPageSourceProvider(delegate, brokenStore);
        delegate.pagesToServe = List.of(bigintPage(123));
        DynamicFilter callerFilter = markerDynamicFilter();

        List<Page> pages = drain(brokenProvider.createPageSource(
                null, null, typedSplit(), new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnB), callerFilter));

        assertEquals(123L, BigintType.BIGINT.getLong(pages.get(0).getBlock(0), 0));
        assertEquals(List.of(columnB), delegate.lastColumns);
        assertSame(callerFilter, delegate.lastDynamicFilter);
    }

    @Test
    void hitServesCachedPagesProjectedToRequestedOrder(@TempDir Path cacheDirectory) throws IOException {
        TypeManager typeManager = bigintTypeManager();
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, typeManager, cacheDirectory, Map.of());
        try (FileSliceStore.WriteSession session = beginAcquired(
                diskStore, sliceKey(), List.of("a", "b"), List.of("bigint", "bigint"))) {
            session.write(bigintPage(1, 2));
            session.complete();
        }
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);
        CachingSplit split = typedSplit();

        // Reversed request order must be projected back correctly; delegate is never touched
        ConnectorPageSource source = diskProvider.createPageSource(
                null, null, split, new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnB, columnA), DynamicFilter.EMPTY);

        assertNull(delegate.lastSplit);
        List<Page> pages = drain(source);
        assertEquals(1, pages.size());
        assertEquals(2, pages.get(0).getChannelCount());
        assertEquals(2L, BigintType.BIGINT.getLong(pages.get(0).getBlock(0), 0));
        assertEquals(1L, BigintType.BIGINT.getLong(pages.get(0).getBlock(1), 0));
    }

    @Test
    void hitWithNoRequestedColumnsStillReturnsRowCounts(@TempDir Path cacheDirectory) throws IOException {
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        try (FileSliceStore.WriteSession session = beginAcquired(
                diskStore, sliceKey(), List.of("a", "b"), List.of("bigint", "bigint"))) {
            session.write(bigintPage(1, 2));
            session.write(bigintPage(3, 4));
            session.complete();
        }
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);

        List<Page> pages = drain(diskProvider.createPageSource(
                null, null, typedSplit(), new ConnectorTableHandle() {},
                Optional.empty(), List.of(), DynamicFilter.EMPTY));

        assertEquals(2, pages.size());
        assertEquals(0, pages.get(0).getChannelCount());
        assertEquals(1, pages.get(0).getPositionCount());
        assertEquals(1, pages.get(1).getPositionCount());
        assertNull(delegate.lastSplit, "cache hit should not read from the delegate");
    }

    @Test
    void hitWithoutTerminalNullStillPublishesOnClose(@TempDir Path cacheDirectory) throws IOException {
        // Delegate serves one page; consumer stops at isFinished() without polling the null
        delegate.pagesToServe = List.of(bigintPage(1, 2));
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);
        CachingSplit split = typedSplit();

        ConnectorPageSource source = diskProvider.createPageSource(
                null, null, split, new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnA), DynamicFilter.EMPTY);

        SourcePage page = source.getNextSourcePage();
        assertEquals(1L, BigintType.BIGINT.getLong(page.getPage().getBlock(0), 0));
        assertTrue(source.isFinished());
        source.close();

        assertTrue(Files.exists(diskStore.fileFor(sliceKey())));
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty());
    }

    @Test
    void untrustedHandleCacheHitStillServesSliceData(@TempDir Path cacheDirectory) throws IOException {
        // The cache-hit path serves provably correct slice bytes regardless of handle provenance.
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        try (FileSliceStore.WriteSession session = beginAcquired(
                diskStore, sliceKey(), List.of("a", "b"), List.of("bigint", "bigint"))) {
            session.write(bigintPage(1, 2));
            session.complete();
        }
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);
        CachingTableHandle untrusted = new CachingTableHandle(
                new ConnectorTableHandle() {},
                new SchemaTableName("schema", "table"),
                withColumnDomains(Map.of(columnA, Domain.singleValue(BigintType.BIGINT, 1L))),
                Map.of("a", columnA, "b", columnB),
                Map.of("a", "bigint", "b", "bigint"),
                false);

        ConnectorPageSource source = diskProvider.createPageSource(
                null, null, typedSplit(), untrusted,
                Optional.empty(), List.of(columnA), DynamicFilter.EMPTY);

        List<Page> pages = drain(source);
        assertEquals(1, pages.size());
        assertEquals(1L, BigintType.BIGINT.getLong(pages.get(0).getBlock(0), 0));
        assertNull(delegate.lastSplit, "cache hit should not read from the delegate");
    }

    @Test
    void untrustedHandleRepopulateFailsLoudlyWithoutCreatingLock(@TempDir Path cacheDirectory) throws IOException {
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);
        CachingTableHandle untrusted = new CachingTableHandle(
                new ConnectorTableHandle() {},
                new SchemaTableName("schema", "table"),
                withColumnDomains(Map.of(columnA, Domain.singleValue(BigintType.BIGINT, 1L))),
                Map.of("a", columnA, "b", columnB),
                Map.of("a", "bigint", "b", "bigint"),
                false);

        TrinoException thrown = assertThrows(TrinoException.class, () ->
                diskProvider.createPageSource(
                        null, null, typedSplit(), untrusted,
                        Optional.empty(), List.of(columnA), DynamicFilter.EMPTY));
        assertTrue(thrown.getMessage().contains("rebuilt from a planning note"));
        assertNull(delegate.lastSplit, "a delegate read must not be driven by an unverified handle");
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty());
    }

    @Test
    void trustedHandleRepopulateProceeds(@TempDir Path cacheDirectory) throws IOException {
        delegate.pagesToServe = List.of(bigintPage(1, 2));
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);
        CachingTableHandle trusted = new CachingTableHandle(
                new ConnectorTableHandle() {},
                new SchemaTableName("schema", "table"),
                withColumnDomains(Map.of(columnA, Domain.singleValue(BigintType.BIGINT, 1L))),
                Map.of("a", columnA, "b", columnB),
                Map.of("a", "bigint", "b", "bigint"),
                true);

        ConnectorPageSource source = diskProvider.createPageSource(
                null, null, typedSplit(), trusted,
                Optional.empty(), List.of(columnA), DynamicFilter.EMPTY);

        List<Page> pages = drain(source);
        assertEquals(1, pages.size());
        assertTrue(Files.exists(diskStore.fileFor(sliceKey())), "trusted handle repopulates the slice");
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty());
    }

    @Test
    void closeBeforeFinishDiscardsPartialSliceAndReleasesLock(@TempDir Path cacheDirectory) throws IOException {
        delegate.pagesToServe = List.of(bigintPage(1, 2), bigintPage(3, 4));
        FileSliceStore diskStore = new FileSliceStore(1024 * 1024, bigintTypeManager(), cacheDirectory, Map.of());
        CachingPageSourceProvider diskProvider = new CachingPageSourceProvider(delegate, diskStore);
        CachingSplit split = typedSplit();

        ConnectorPageSource source = diskProvider.createPageSource(
                null, null, split, new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnA), DynamicFilter.EMPTY);

        source.getNextSourcePage();
        source.close();

        assertFalse(Files.exists(diskStore.fileFor(sliceKey())));
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty(), "close before finish must remove lock and temp files");
    }

    @Test
    void unknownRequestedColumnDegradesToDelegate() {
        delegate.pagesToServe = List.of();
        CachingSplit split = split();
        ConnectorTableHandle callerTable = new ConnectorTableHandle() {};

        ConnectorPageSource source = provider.createPageSource(
                null, null, split, callerTable,
                Optional.empty(), List.of(columnB, new ColumnHandle() {}), DynamicFilter.EMPTY);

        assertSame(split.getDelegateSplit(), delegate.lastSplit);
        assertSame(split.getDelegateTableHandle(), delegate.lastTable);
        // Degraded read keeps the caller's requested columns
        assertEquals(2, delegate.lastColumns.size());
        assertSame(source, delegate.lastSource);
    }

    @Test
    void plainSplitsPassThroughUnchanged() {
        ConnectorSplit plainSplit = new ConnectorSplit() {};
        ConnectorTableHandle plainTable = new ConnectorTableHandle() {};
        List<ColumnHandle> columns = List.of(columnA);
        delegate.pagesToServe = List.of();
        ConnectorPageSource delegateSource = provider.createPageSource(
                null, null, plainSplit, plainTable,
                Optional.empty(), columns, DynamicFilter.EMPTY);

        assertSame(plainSplit, delegate.lastSplit);
        assertSame(plainTable, delegate.lastTable);
        assertEquals(columns, delegate.lastColumns);
        assertSame(delegateSource, delegate.lastSource);
    }

    @Test
    void oversizeSliceNeverPublishesAndReleasesLock(@TempDir Path cacheDirectory) throws IOException {
        delegate.pagesToServe = List.of(bigintPage(1, 2));
        // Cap smaller than one page: everything is over cap from the first page
        FileSliceStore tinyStore = new FileSliceStore(1, bigintTypeManager(), cacheDirectory, Map.of());
        CachingPageSourceProvider tinyProvider = new CachingPageSourceProvider(delegate, tinyStore);
        CachingSplit split = typedSplit();

        ConnectorPageSource source = tinyProvider.createPageSource(
                null, null, split, new ConnectorTableHandle() {},
                Optional.empty(), List.of(columnA), DynamicFilter.EMPTY);

        List<Page> emitted = drain(source);
        assertEquals(1, emitted.size());
        assertEquals(1L, BigintType.BIGINT.getLong(emitted.get(0).getBlock(0), 0));
        assertFalse(Files.exists(tinyStore.fileFor(sliceKey())));
        assertTrue(leftoverArtifacts(cacheDirectory).isEmpty(), "oversize abort must remove lock and temp files");
    }
}
