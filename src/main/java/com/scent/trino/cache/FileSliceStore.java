package com.scent.trino.cache;

import com.scent.trino.constants.WriteResult;
import com.scent.trino.exceptions.ParquetSchemaMismatchException;
import io.airlift.units.Duration;
import io.trino.spi.Page;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.type.TypeManager;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Worker-local cache of Parquet slices. */
@Slf4j
public final class FileSliceStore {
    private final long maxBytes;
    private final TypeManager typeManager;
    private final Path storageDirectory;
    private final Map<String, Duration> refreshByTable;

    private static final long HEARTBEAT_MILLIS = 5_000;
    private static final long STALE_MILLIS = 15_000;
    private static final ScheduledExecutorService HEARTBEATS = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "scent-cache-lock-heartbeat");
        thread.setDaemon(true);
        return thread;
    });

    public FileSliceStore(long maxBytes, TypeManager typeManager, Path storageDirectory, Map<String, Duration> refreshByTable) {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be positive, got: " + maxBytes);
        }
        this.maxBytes = maxBytes;
        this.typeManager = typeManager;
        this.storageDirectory = storageDirectory;
        this.refreshByTable = Map.copyOf(refreshByTable);
    }

    /** A slice older than its table's refresh window reads as absent, so the next populate rewrites it. */
    private boolean expired(CacheKey key, Path file) {
        Duration refresh = refreshByTable.get(key.getTable().toString());
        if (refresh == null) {
            return false;
        }
        try {
            long ageMillis = System.currentTimeMillis() - Files.getLastModifiedTime(file).toMillis();
            if (ageMillis >= refresh.getValue(java.util.concurrent.TimeUnit.MILLISECONDS)) {
                log.debug("[SCENT] slice expired for {} (age {} ms > refresh {})", key, ageMillis, refresh);
                return true;
            }
            return false;
        }
        catch (IOException e) {
            log.debug("[SCENT] failed to stat slice {} for freshness: {}", key, e.toString());
            return false;
        }
    }

    Optional<ConnectorPageSource> openRead(CacheKey key, List<Integer> channelIndexes, List<String> channelTypes) {
        if (storageDirectory == null || typeManager == null) {
            return Optional.empty();
        }
        Path file = fileFor(key);
        if (!Files.exists(file)) {
            return Optional.empty();
        }
        if (expired(key, file)) {
            // Bounded staleness (ADR-007 version:none): the slice served its refresh window, so
            // it reads as a miss and the next populate overwrites it in place.
            return Optional.empty();
        }
        try {
            ConnectorPageSource pageSource = ParquetSliceReader.open(file, channelIndexes, channelTypes, typeManager);
            log.debug("[SCENT] loaded slice {} from Parquet on disk", key);
            return Optional.of(pageSource);
        }
        catch (ParquetSchemaMismatchException e) {
            try {
                invalidate(key);
            }
            catch (IOException invalidationFailure) {
                e.addSuppressed(invalidationFailure);
                log.warn("[SCENT] failed to invalidate schema-mismatched slice {}", key, e);
            }
            log.warn("[SCENT] schema mismatch for slice {}; treating it as a cache miss", key, e);
            return Optional.empty();
        }
        catch (Exception e) {
            log.warn("[SCENT] failed to read Parquet slice {}; treating as miss", key, e);
            return Optional.empty();
        }
    }

    sealed interface WriteClaim permits WriteClaim.Acquired, WriteClaim.AlreadyCached, WriteClaim.Unavailable {
        record Acquired(WriteSession session) implements WriteClaim {}
        record AlreadyCached() implements WriteClaim {}
        record Unavailable() implements WriteClaim {}
    }

    WriteClaim beginWrite(CacheKey key, List<String> columnNames, List<String> columnTypes) throws IOException, RuntimeException {
        if (storageDirectory == null || typeManager == null) {
            log.debug("[SCENT] cannot populate slice {} because the file store is disabled", key);
            return new WriteClaim.Unavailable();
        }
        Path target = fileFor(key);
        Path lock = target.resolveSibling(key.getVersion() + ".populate.lock");
        try {
            Files.createDirectories(target.getParent());
        }
        catch (IOException e) {
            log.error("[SCENT] failed to create cache directory for slice {}: {}", key, e.toString());
            throw e;
        }
        String attempt = UUID.randomUUID().toString();
        if (!claimLock(lock, attempt)) {
            log.debug("[SCENT] populate lock unavailable for slice {}; serving this request uncached", key);
            return new WriteClaim.Unavailable();
        }
        try {
            // Double-check under the lock: a previous writer may have published and unlocked
            // between openRead() miss and claimLock().
            if (Files.exists(target) && !expired(key, target)) {
                releaseLock(lock, attempt);
                log.debug("[SCENT] slice {} was published before write started; using existing file", key);
                return new WriteClaim.AlreadyCached();
            }
            WriteSession session = new WriteSession(
                    ParquetSliceWriter.open(target, attempt, columnNames, columnTypes, typeManager), maxBytes, lock, attempt);
            log.debug("[SCENT] started populate for slice {} with attempt {}", key, attempt);
            return new WriteClaim.Acquired(session);
        }
        catch (IOException | RuntimeException e) {
            try {
                releaseLock(lock, attempt);
            }
            catch (IOException cleanupFailure) {
                e.addSuppressed(cleanupFailure);
            }
            log.error("[SCENT] failed to start populate for slice {}: {}", key, e.toString());
            throw e;
        }
    }

    private static boolean claimLock(Path lock, String attempt) throws IOException {
        try {
            Files.writeString(
                    lock,
                    attempt,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE
            );
            log.debug("[SCENT] claimed populate lock {} for attempt {}", lock, attempt);
            return true;
        } catch (FileAlreadyExistsException exists) {
            String previousAttempt = Files.readString(lock).trim();
            if (isLockFresh(lock)) {
                log.debug("[SCENT] populate lock {} is fresh; attempt {} backs off (owner {})", lock, attempt, previousAttempt);
                return false;
            }
            log.debug("[SCENT] populate lock {} is stale; attempt {} will try takeover from {}", lock, attempt, previousAttempt);
            boolean takeoverCreated = false;
            Path takeover = lock.resolveSibling(lock.getFileName() + ".new");
            try {
                Files.writeString(
                        takeover,
                        attempt,
                        StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE_NEW,
                        StandardOpenOption.WRITE
                );
                takeoverCreated = true;

                //to check if another worker took over first, acquired the lock and started processing
                if (isLockFresh(lock)) {
                    log.debug("[SCENT] populate lock {} became fresh during takeover; attempt {} backs off", lock, attempt);
                    return false;
                }

                Files.move(
                        takeover,
                        lock,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING
                );
                log.info("[SCENT] took over stale populate lock {} from attempt {} with attempt {}", lock, previousAttempt, attempt);

            } catch (IOException e) {
                // Takeover failed. Preserve the previous lock and tmp file.
                // The previous worker might still be processing and could resume.
                log.warn("[SCENT] failed to take over stale populate lock {}: {}", lock, e.toString());
                return false;
            } finally {
                //This ensures that a worker who successfully creates the takeover file deletes it
                if (takeoverCreated) {
                    try {
                        if (Files.deleteIfExists(takeover)) {
                            log.debug("[SCENT] deleted takeover temp file {}", takeover);
                        }
                    } catch (IOException e) {
                        log.warn("[SCENT] failed to delete takeover temp file {}: {}", takeover, e.toString());
                    }
                }
            }

            cleanupTmpFile(lock, previousAttempt);
            return true;
        }
        catch (IOException e) {
            log.error("[SCENT] failed to create populate lock {}: {}", lock, e.toString());
            throw e;
        }
    }

    private static void releaseLock(Path lock, String attempt) throws IOException {
        try {
            if (Files.readString(lock).trim().equals(attempt)) {
                Files.deleteIfExists(lock);
            }
        }
        catch (NoSuchFileException e) {
            log.error("[SCENT] failed to release lock {}: {}", lock, e.toString());
            throw new IOException("Cannot release populate lock for attempt " + attempt + ": lock file does not exist: " + lock, e);
        }
    }

    private static void cleanupTmpFile(Path lock, String attempt) {
        Path temporary = lock.resolveSibling("slice-" + attempt + ".parquet.tmp");
        try {
            if (Files.deleteIfExists(temporary)) {
                log.debug("[SCENT] deleted stale temp Parquet file for attempt {}", attempt);
            }
        } catch (IOException e) {
            log.warn("[SCENT] failed to delete stale temp Parquet file {}: {}", temporary, e.toString());
        }
    }

    private static boolean isLockFresh(Path lock) throws IOException {
        return System.currentTimeMillis() - Files.getLastModifiedTime(lock).toMillis() <= STALE_MILLIS;
    }

    /**
     * Hierarchical layout per ADR-006: root/table/partition/version.parquet. Sharding by table and
     * partition keeps every directory small, so lookups stay cheap and renames stay fast even when
     * the cache holds hundreds of thousands of slices.
     */
    Path fileFor(CacheKey key)
    {
        return storageDirectory
                .resolve(key.getTable().toString())
                .resolve(key.canonicalPartition().replace('/', '_'))
                .resolve(key.getVersion() + ".parquet");
    }

    void invalidate(CacheKey key) throws IOException {
        Files.deleteIfExists(fileFor(key));
    }

    public boolean isEnabled() {
        return storageDirectory != null && typeManager != null;
    }

    static final class WriteSession implements AutoCloseable {
        private final ParquetSliceWriter.StreamingWriter writer;
        private final long maxBytes;
        private long bytes;
        private boolean aborted;
        private boolean finished;
        private final Path lock;
        private final String attempt;
        private final java.util.concurrent.ScheduledFuture<?> heartbeat;

        private WriteSession(ParquetSliceWriter.StreamingWriter writer, long maxBytes, Path lock, String attempt) {
            this.writer = writer;
            this.maxBytes = maxBytes;
            this.lock = lock;
            this.attempt = attempt;
            this.heartbeat = HEARTBEATS.scheduleAtFixedRate(() -> {
                try {
                    if (Files.exists(lock) && Files.readString(lock).equals(attempt)) {
                        Files.setLastModifiedTime(lock, java.nio.file.attribute.FileTime.fromMillis(System.currentTimeMillis()));
                    }
                }
                catch (IOException ignored) {}
            }, HEARTBEAT_MILLIS, HEARTBEAT_MILLIS, TimeUnit.MILLISECONDS);
        }

        WriteResult write(Page page) throws IOException {
            if (finished || aborted) {
                return WriteResult.CLOSED;
            }
            long pageBytes = page.getSizeInBytes();
            if (pageBytes > maxBytes - bytes) {
                abort();
                return WriteResult.CAP_EXCEEDED;
            }
            try {
                writer.write(page);
                bytes += pageBytes;
                return WriteResult.WRITTEN;
            }
            catch (IOException | RuntimeException e) {
                abort();
                throw e;
            }
        }

        //a write session can be completed only if it hasn't already finished or been aborted.
        void complete() throws IOException {
            if (!finished && !aborted) {
                finished = true;
                try { writer.complete(); }
                finally { cleanupLock(); }
            }
        }

        void abort() throws IOException {
            if (!finished && !aborted) {
                aborted = true;
                try { writer.abort(); }
                finally { cleanupLock(); }
            }
        }

        private void cleanupLock() throws IOException {
            heartbeat.cancel(false);
            releaseLock(lock, attempt);
        }

        @Override
        public void close() throws IOException {
            abort();
        }
    }
}