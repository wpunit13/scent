package com.scent.trino.cache;

import com.scent.trino.constants.WriteResult;
import io.airlift.slice.Slices;
import io.airlift.units.Duration;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileSliceStoreTest {
    private static final long STALE_AGE_MILLIS = 20_000;
    private static final TypeManager TYPE_MANAGER = (TypeManager) java.lang.reflect.Proxy.newProxyInstance(
            TypeManager.class.getClassLoader(),
            new Class<?>[] {TypeManager.class},
            (proxy, method, arguments) -> {
                if (!method.getName().equals("fromSqlType")) {
                    return null;
                }
                return switch ((String) arguments[0]) {
                    case "bigint" -> BigintType.BIGINT;
                    case "varchar" -> VarcharType.VARCHAR;
                    default -> throw new IllegalArgumentException("Unexpected type: " + arguments[0]);
                };
            });

    private static CacheKey key(String table) {
        return CacheKey.of(new SchemaTableName("schema", table), TupleDomain.all());
    }

    private static Path lockFor(FileSliceStore store, CacheKey key) {
        return store.fileFor(key).resolveSibling(key.getVersion() + ".populate.lock");
    }

    private static FileSliceStore.WriteSession beginAcquired(
            FileSliceStore store,
            CacheKey key,
            List<String> columnNames,
            List<String> columnTypes) throws IOException {
        FileSliceStore.WriteClaim claim = store.beginWrite(key, columnNames, columnTypes);
        return assertInstanceOf(FileSliceStore.WriteClaim.Acquired.class, claim).session();
    }

    private static void ageFile(Path path, long ageMillis) throws IOException {
        Files.setLastModifiedTime(path, FileTime.fromMillis(System.currentTimeMillis() - ageMillis));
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

    private static Page page(long number, String text) {
        BlockBuilder numberBlock = BigintType.BIGINT.createBlockBuilder(null, 1);
        BigintType.BIGINT.writeLong(numberBlock, number);
        BlockBuilder textBlock = VarcharType.VARCHAR.createBlockBuilder(null, 1);
        VarcharType.VARCHAR.writeSlice(textBlock, Slices.utf8Slice(text));
        return new Page(numberBlock.build(), textBlock.build());
    }

    private static List<Page> drain(ConnectorPageSource source) throws IOException {
        List<Page> pages = new ArrayList<>();
        try {
            while (true) {
                var next = source.getNextSourcePage();
                if (next == null) {
                    return pages;
                }
                pages.add(next.getPage());
            }
        }
        finally {
            source.close();
        }
    }

    @Test
    void disabledWithoutDiskDirectoryOrTypeManager() throws IOException {
        FileSliceStore noDir = new FileSliceStore(100, TYPE_MANAGER, null, Map.of());
        FileSliceStore noTypeManager = new FileSliceStore(100, null, Path.of("unused"), Map.of());

        assertFalse(noDir.isEnabled());
        assertFalse(noTypeManager.isEnabled());
        assertInstanceOf(FileSliceStore.WriteClaim.Unavailable.class,
                noDir.beginWrite(key("disabled"), List.of("n"), List.of("bigint")));
        assertInstanceOf(FileSliceStore.WriteClaim.Unavailable.class,
                noTypeManager.beginWrite(key("disabled"), List.of("n"), List.of("bigint")));
    }

    @Test
    void usesHierarchicalFileLayout(@TempDir Path directory) {
        FileSliceStore store = new FileSliceStore(100, TYPE_MANAGER, directory, Map.of());
        Path file = store.fileFor(key("orders"));

        assertEquals(directory.resolve("schema.orders").resolve(key("orders").canonicalPartition().replace('/', '_'))
                .resolve(key("orders").getVersion() + ".parquet"), file);
    }

    @Test
    void completedSessionPublishesParquetDeletesLockAndCanBeReadFromNewStore(@TempDir Path directory) throws IOException {
        CacheKey key = key("persisted");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        Path lock = lockFor(store, key);
        Page first = page(42, "hello");
        Page second = page(84, "world");

        try (FileSliceStore.WriteSession session = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"))) {
            assertTrue(Files.exists(lock), "lock file must exist while write session is active");
            assertFalse(Files.readString(lock).trim().isEmpty(), "lock payload must hold an attempt id");
            assertEquals(WriteResult.WRITTEN, session.write(first));
            assertTrue(Files.notExists(store.fileFor(key)), "slice must stay hidden before complete()");
            assertEquals(WriteResult.WRITTEN, session.write(second));
            session.complete();
        }

        assertTrue(Files.size(store.fileFor(key)) > 0);
        assertTrue(leftoverArtifacts(directory).isEmpty(), "complete() must clean up lock and temp files");

        FileSliceStore freshStore = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        List<Page> loaded = drain(freshStore.openRead(key, List.of(0, 1), List.of("bigint", "varchar")).orElseThrow());
        assertEquals(2, loaded.size());
        assertEquals(42, BigintType.BIGINT.getLong(loaded.get(0).getBlock(0), 0));
        assertEquals("hello", VarcharType.VARCHAR.getSlice(loaded.get(0).getBlock(1), 0).toStringUtf8());
        assertEquals(84, BigintType.BIGINT.getLong(loaded.get(1).getBlock(0), 0));
        assertEquals("world", VarcharType.VARCHAR.getSlice(loaded.get(1).getBlock(1), 0).toStringUtf8());
    }

    @Test
    void expiredSliceReadsAsMissAndAllowsRepopulation(@TempDir Path directory) throws Exception {
        CacheKey key = key("ttl");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of("schema.ttl", Duration.valueOf("0s")));
        try (FileSliceStore.WriteSession session = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"))) {
            session.write(page(1, "stale"));
            session.complete();
        }

        // A zero refresh window makes every slice immediately older than its window.
        assertTrue(store.openRead(key, List.of(0, 1), List.of("bigint", "varchar")).isEmpty());

        // An expired cache entry should be replaced, not treated as an existing valid entry.
        try (FileSliceStore.WriteSession repopulate = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"))) {
            repopulate.write(page(2, "refreshed"));
            repopulate.complete();
        }

        // Without a refresh entry the same slice still serves the refreshed data.
        FileSliceStore noTtl = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        List<Page> loaded = drain(noTtl.openRead(key, List.of(0, 1), List.of("bigint", "varchar")).orElseThrow());
        assertEquals(2, BigintType.BIGINT.getLong(loaded.get(0).getBlock(0), 0));
        assertEquals("refreshed", VarcharType.VARCHAR.getSlice(loaded.get(0).getBlock(1), 0).toStringUtf8());
    }

    @Test
    void freshSliceServesWithinItsRefreshWindow(@TempDir Path directory) throws Exception {
        CacheKey key = key("fresh");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of("schema.fresh", Duration.valueOf("1h")));
        try (FileSliceStore.WriteSession session = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"))) {
            session.write(page(7, "fresh"));
            session.complete();
        }

        assertTrue(store.openRead(key, List.of(0, 1), List.of("bigint", "varchar")).isPresent());
    }

    @Test
    void readLoadsOnlyRequestedColumn(@TempDir Path directory) throws IOException {
        CacheKey key = key("projection");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        try (FileSliceStore.WriteSession session = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"))) {
            session.write(page(17, "only requested"));
            session.complete();
        }

        List<Page> loaded = drain(store.openRead(key, List.of(1), List.of("bigint", "varchar")).orElseThrow());
        assertEquals(1, loaded.size());
        assertEquals(1, loaded.get(0).getChannelCount());
        assertEquals("only requested", VarcharType.VARCHAR.getSlice(loaded.get(0).getBlock(0), 0).toStringUtf8());
    }

    @Test
    void missingSliceIsCacheMiss(@TempDir Path directory) {
        FileSliceStore store = new FileSliceStore(100, TYPE_MANAGER, directory, Map.of());
        assertTrue(store.openRead(key("missing"), List.of(0), List.of("bigint")).isEmpty());
    }

    @Test
    void abortDeletesTemporaryFileAndLockAndDoesNotPublishSlice(@TempDir Path directory) throws IOException {
        CacheKey key = key("aborted");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        FileSliceStore.WriteSession session = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"));
        assertEquals(WriteResult.WRITTEN, session.write(page(1, "partial")));

        session.abort();

        assertFalse(Files.exists(store.fileFor(key)));
        assertTrue(leftoverArtifacts(directory).isEmpty(), "abort() must delete both .parquet.tmp and .populate.lock");
        assertTrue(store.openRead(key, List.of(0), List.of("bigint")).isEmpty());
    }

    @Test
    void perSliceLimitAbortsSessionAndReleasesLock(@TempDir Path directory) throws IOException {
        CacheKey tooLarge = key("large");
        CacheKey withinLimit = key("small");
        FileSliceStore store = new FileSliceStore(40, TYPE_MANAGER, directory, Map.of());

        try (FileSliceStore.WriteSession session = beginAcquired(store, tooLarge, List.of("n", "v"), List.of("bigint", "varchar"))) {
            assertEquals(WriteResult.CAP_EXCEEDED, session.write(page(1, "this value pushes the page over the limit")));
        }
        try (FileSliceStore.WriteSession session = beginAcquired(store, withinLimit, List.of("n", "v"), List.of("bigint", "varchar"))) {
            assertEquals(WriteResult.WRITTEN, session.write(page(2, "x")));
            session.complete();
        }

        assertFalse(Files.exists(store.fileFor(tooLarge)));
        assertTrue(Files.exists(store.fileFor(withinLimit)));
        assertTrue(leftoverArtifacts(directory).isEmpty());
    }

    @Test
    void beginWriteReturnsUnavailableWhileFreshLockIsHeld(@TempDir Path directory) throws IOException {
        CacheKey key = key("locked");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        Path lock = lockFor(store, key);

        try (FileSliceStore.WriteSession winner = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"))) {
            String winnerAttempt = Files.readString(lock).trim();

            FileSliceStore.WriteClaim loser = store.beginWrite(key, List.of("n", "v"), List.of("bigint", "varchar"));
            assertInstanceOf(FileSliceStore.WriteClaim.Unavailable.class, loser);
            assertEquals(winnerAttempt, Files.readString(lock).trim(), "loser must not disturb winner's lock");

            winner.write(page(9, "winner"));
            winner.complete();
        }

        assertTrue(leftoverArtifacts(directory).isEmpty());
    }

    @Test
    void youngEmptyLockCausesBackoff(@TempDir Path directory) throws IOException {
        CacheKey key = key("young-empty");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        Path lock = lockFor(store, key);
        Files.createDirectories(lock.getParent());
        Files.writeString(lock, "");

        FileSliceStore.WriteClaim claim = store.beginWrite(key, List.of("n", "v"), List.of("bigint", "varchar"));
        assertInstanceOf(FileSliceStore.WriteClaim.Unavailable.class, claim);
        assertTrue(Files.exists(lock));
        assertEquals("", Files.readString(lock));
    }

    @Test
    void staleEmptyLockIsTakenOver(@TempDir Path directory) throws IOException {
        CacheKey key = key("stale-empty");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        Path lock = lockFor(store, key);
        Files.createDirectories(lock.getParent());
        Files.writeString(lock, "");
        ageFile(lock, STALE_AGE_MILLIS);

        try (FileSliceStore.WriteSession session = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"))) {
            assertFalse(Files.readString(lock).trim().isEmpty(), "takeover must write the new attempt id");
            session.write(page(5, "recovered"));
            session.complete();
        }

        assertTrue(Files.exists(store.fileFor(key)));
        assertTrue(leftoverArtifacts(directory).isEmpty());
    }

    @Test
    void staleLockIsTakenOverAndCleansUpDeadTempFile(@TempDir Path directory) throws IOException {
        CacheKey key = key("stale-takeover");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        Path lock = lockFor(store, key);
        Path deadTemp = lock.resolveSibling("slice-dead-attempt.parquet.tmp");
        Files.createDirectories(lock.getParent());
        Files.writeString(lock, "dead-attempt");
        Files.writeString(deadTemp, "partial garbage");
        ageFile(lock, STALE_AGE_MILLIS);

        try (FileSliceStore.WriteSession session = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"))) {
            String newAttempt = Files.readString(lock).trim();
            assertNotEquals("dead-attempt", newAttempt);
            assertFalse(Files.exists(deadTemp), "takeover must remove the dead attempt's temp file");
            session.write(page(11, "taken over"));
            session.complete();
        }

        assertTrue(Files.exists(store.fileFor(key)));
        assertTrue(leftoverArtifacts(directory).isEmpty());
    }

    @Test
    void beginWriteReturnsAlreadyCachedAndReleasesLockWhenFreshSliceExists(@TempDir Path directory) throws IOException {
        CacheKey key = key("already-cached");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of("schema.already-cached", Duration.valueOf("1h")));
        try (FileSliceStore.WriteSession session = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"))) {
            session.write(page(1, "published"));
            session.complete();
        }

        FileSliceStore.WriteClaim claim = store.beginWrite(key, List.of("n", "v"), List.of("bigint", "varchar"));

        assertInstanceOf(FileSliceStore.WriteClaim.AlreadyCached.class, claim);
        assertTrue(leftoverArtifacts(directory).isEmpty(), "AlreadyCached must release the lock immediately");
    }

    @Test
    void abortAndCompleteDoNotDeleteLockOwnedByAnotherAttempt(@TempDir Path directory) throws IOException {
        CacheKey key = key("stolen-lock");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        Path lock = lockFor(store, key);

        // Case 1: abort() after another worker replaced the lock
        FileSliceStore.WriteSession aborted = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"));
        Files.writeString(lock, "replacement-attempt-1");
        aborted.abort();
        assertEquals("replacement-attempt-1", Files.readString(lock));
        Files.deleteIfExists(lock);

        // Case 2: complete() after another worker replaced the lock
        FileSliceStore.WriteSession completed = beginAcquired(store, key, List.of("n", "v"), List.of("bigint", "varchar"));
        completed.write(page(3, "late"));
        Files.writeString(lock, "replacement-attempt-2");
        completed.complete();
        assertEquals("replacement-attempt-2", Files.readString(lock));
    }

    @Test
    void beginWriteReleasesLockIfWriterOpenFails(@TempDir Path directory) {
        CacheKey key = key("open-fails");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());

        assertThrows(IllegalArgumentException.class,
                () -> store.beginWrite(key, List.of("n"), List.of("unknown_type")));
        assertFalse(Files.exists(lockFor(store, key)), "lock must be released when ParquetSliceWriter.open fails");
    }

    @Test
    void concurrentBeginWriteAllowsExactlyOneWriter(@TempDir Path directory) throws Exception {
        int threads = 8;
        CacheKey key = key("concurrent-cold");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        CyclicBarrier barrier = new CyclicBarrier(threads);
        AtomicInteger acquired = new AtomicInteger();
        AtomicInteger unavailable = new AtomicInteger();

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Future<FileSliceStore.WriteClaim>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return store.beginWrite(key, List.of("n", "v"), List.of("bigint", "varchar"));
                }));
            }
            FileSliceStore.WriteSession winner = null;
            for (Future<FileSliceStore.WriteClaim> future : futures) {
                FileSliceStore.WriteClaim claim = future.get(10, TimeUnit.SECONDS);
                if (claim instanceof FileSliceStore.WriteClaim.Acquired a) {
                    acquired.incrementAndGet();
                    winner = a.session();
                }
                else if (claim instanceof FileSliceStore.WriteClaim.Unavailable) {
                    unavailable.incrementAndGet();
                }
            }
            assertEquals(1, acquired.get(), "exactly one thread must acquire the cold-slice lock");
            assertEquals(threads - 1, unavailable.get(), "all other threads must back off");
            winner.write(page(99, "only once"));
            winner.complete();
        }

        assertTrue(leftoverArtifacts(directory).isEmpty());
    }

    @Test
    void concurrentStaleLockTakeoverAllowsExactlyOneWriter(@TempDir Path directory) throws Exception {
        int threads = 8;
        CacheKey key = key("concurrent-stale");
        FileSliceStore store = new FileSliceStore(1024 * 1024, TYPE_MANAGER, directory, Map.of());
        Path lock = lockFor(store, key);
        Files.createDirectories(lock.getParent());
        Files.writeString(lock, "dead-owner");
        ageFile(lock, STALE_AGE_MILLIS);

        CyclicBarrier barrier = new CyclicBarrier(threads);
        List<FileSliceStore.WriteSession> winners = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Future<FileSliceStore.WriteClaim>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return store.beginWrite(key, List.of("n", "v"), List.of("bigint", "varchar"));
                }));
            }
            for (Future<FileSliceStore.WriteClaim> future : futures) {
                if (future.get(10, TimeUnit.SECONDS) instanceof FileSliceStore.WriteClaim.Acquired a) {
                    winners.add(a.session());
                }
            }
            try {
                assertEquals(1, winners.size(), "only one contender may win a stale-lock takeover");
            }
            finally {
                for (FileSliceStore.WriteSession session : winners) {
                    session.abort();
                }
            }
        }

        assertTrue(leftoverArtifacts(directory).isEmpty());
    }

    @Test
    void rejectsNonPositiveLimit() {
        assertThrows(IllegalArgumentException.class, () -> new FileSliceStore(0, TYPE_MANAGER, Path.of("unused"), Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new FileSliceStore(-1, TYPE_MANAGER, Path.of("unused"), Map.of()));
    }
}
