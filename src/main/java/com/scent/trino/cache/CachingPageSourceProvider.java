package com.scent.trino.cache;

import com.scent.trino.constants.WriteResult;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SourcePage;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import java.util.Optional;

@Slf4j
public class CachingPageSourceProvider implements ConnectorPageSourceProvider {
    private final ConnectorPageSourceProvider delegate;
    private final FileSliceStore sliceStore;

    public CachingPageSourceProvider(
            ConnectorPageSourceProvider delegate,
            FileSliceStore sliceStore) {
        this.delegate = Objects.requireNonNull(delegate, "delegate is null");
        this.sliceStore = Objects.requireNonNull(sliceStore, "sliceStore is null");
    }

    @Override
    public ConnectorPageSource createPageSource(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorSplit split,
            ConnectorTableHandle table,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<ColumnHandle> columns,
            DynamicFilter dynamicFilter) {
        if (split instanceof CachingSplit caching) {
            int[] channels = channelsFor(columns, caching);
            if (channels != null) {
                List<Integer> channelList = Arrays.stream(channels).boxed().toList();
                Optional<ConnectorPageSource> cached = sliceStore.openRead(
                        caching.getCacheKey(), channelList, caching.cachedChannelTypes());
                if (cached.isPresent()) {
                    log.debug("[SCENT] cache hit for {}", caching.getCacheKey());
                    return cached.get();
                }
                // A note-rebuilt delegate handle has lost the delegate-side predicate, so a delegate
                // read driven by this scan would return unfiltered rows while the scan claims a
                // predicate. Failing loudly instead: the cache hit above stays safe, and the next
                // successful planning cycle verifies the handle through the delegate.
                if (table instanceof CachingTableHandle handle && !handle.isDelegateHandleTrusted()) {
                    throw new TrinoException(GENERIC_INTERNAL_ERROR,
                            "SCENT cannot repopulate slice " + caching.getCacheKey()
                                    + " from the delegate: the cached delegate handle was rebuilt from a planning note and needs one "
                                    + "successful query against the delegate to be verified again");
                }

                FileSliceStore.WriteClaim claim;
                try {
                    claim = sliceStore.beginWrite(caching.getCacheKey(), caching.cachedChannelNames(), caching.cachedChannelTypes());
                }
                catch (IOException e) {
                    log.error("[SCENT] failed to claim slice write {}, executing uncached", caching.getCacheKey(), e);
                    claim = new FileSliceStore.WriteClaim.Unavailable();
                }

                if (claim instanceof FileSliceStore.WriteClaim.AlreadyCached) {
                    Optional<ConnectorPageSource> racedHit = sliceStore.openRead(
                            caching.getCacheKey(), channelList, caching.cachedChannelTypes());
                    if (racedHit.isPresent()) {
                        log.debug("[SCENT] cache hit after lock race for {}", caching.getCacheKey());
                        return racedHit.get();
                    }
                    // if expired or invalidated in the meantime — fall through to delegate
                    claim = new FileSliceStore.WriteClaim.Unavailable();
                }

                if (!(claim instanceof FileSliceStore.WriteClaim.Acquired(var writeSession))) {
                    log.debug("[SCENT] cache miss for cache key {}", caching.getCacheKey());
                    return delegate.createPageSource(transaction, session, caching.getDelegateSplit(),
                            caching.getDelegateTableHandle(), tableCredentials, columns, dynamicFilter);
                }
                try {
                    log.debug("[SCENT] cache miss for cache key {}, populating...", caching.getCacheKey());
                    ConnectorPageSource source = delegate.createPageSource(
                            transaction,
                            session,
                            caching.getDelegateSplit(),
                            caching.getDelegateTableHandle(),
                            tableCredentials,
                            // Raw slice read: all columns, no dynamic filter, so the slice is reusable
                            caching.cachedChannelOrder(),
                            DynamicFilter.EMPTY);
                    return new PopulatingPageSource(source, caching, channels, writeSession);
                }
                catch (RuntimeException | Error e) {
                    try { writeSession.abort(); }
                    catch (IOException cleanup) { e.addSuppressed(cleanup); }
                    throw e;
                }
            }
            // Requested column unknown to the cached layout (e.g. schema changed mid-flight):
            // degrade to the delegate read for this split.
            log.debug("[SCENT] unknown requested column for {}, passing through", caching.getCacheKey());
            if (table instanceof CachingTableHandle handle && !handle.isDelegateHandleTrusted()) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR,
                        "SCENT cannot read slice " + caching.getCacheKey()
                                + " from the delegate: the cached delegate handle was rebuilt from a planning note and needs one "
                                + "successful query against the delegate to be verified again");
            }
            return delegate.createPageSource(
                    transaction,
                    session,
                    caching.getDelegateSplit(),
                    caching.getDelegateTableHandle(),
                    tableCredentials,
                    columns,
                    dynamicFilter);
        }
        return delegate.createPageSource(
                transaction,
                session,
                split,
                unwrap(table),
                tableCredentials,
                columns,
                dynamicFilter);
    }

    /**
     * Channel index of each requested column in the cached layout, or null when a requested
     * column is unknown to the layout — the read then degrades to the delegate (and the
     * populate path refreshes the slice).
     */
    private static int[] channelsFor(List<ColumnHandle> columns, CachingSplit split) {
        int[] channels = new int[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            channels[i] = split.cachedChannelIndex(columns.get(i));
            if (channels[i] < 0) {
                return null;
            }
        }
        return channels;
    }

    /**
     * Projects cached pages to the requested channels. Blocks are shared, never copied:
     * Trino blocks are immutable once built.
     */
    private static Page projectPage(Page page, int[] channels) {
        if (channels.length == 0) {
            return new Page(page.getPositionCount());
        }
        Block[] blocks = new Block[channels.length];
        for (int channel = 0; channel < channels.length; channel++) {
            blocks[channel] = page.getBlock(channels[channel]);
        }
        return new Page(page.getPositionCount(), blocks);
    }

    private static ConnectorTableHandle unwrap(ConnectorTableHandle table) {
        return table instanceof CachingTableHandle caching ? caching.getDelegateHandle() : table;
    }

    /**
     * Streaming tee over the delegate read: emits requested-column pages to the engine while
     * writing the raw slice to a temporary Parquet file. The file is published only on clean
     * exhaustion; an early close or an oversized slice aborts the write.
     */
    private static final class PopulatingPageSource implements ConnectorPageSource {
        private final ConnectorPageSource delegate;
        private final CachingSplit split;
        private final int[] channels;
        private FileSliceStore.WriteSession writeSession;
        private boolean cacheable;
        private boolean completionHandled;

        PopulatingPageSource(
                ConnectorPageSource delegate,
                CachingSplit split,
                int[] channels,
                FileSliceStore.WriteSession writeSession) {
            this.delegate = delegate;
            this.split = split;
            this.channels = channels;
            this.writeSession = writeSession;
            this.cacheable = writeSession != null;
        }

        @Override
        public SourcePage getNextSourcePage() {
            try {
                SourcePage raw = delegate.getNextSourcePage();
                if (raw == null) {
                    publishIfComplete();
                    return null;
                }
                appendToStore(raw.getPage());
                return SourcePage.create(projectPage(raw.getPage(), channels));
            }
            catch (RuntimeException | Error e) {
                cacheable = false;
                abortWriteSession();
                throw e;
            }
        }

        @Override
        public long getCompletedBytes()
        {
            return delegate.getCompletedBytes();
        }

        @Override
        public long getReadTimeNanos()
        {
            return delegate.getReadTimeNanos();
        }

        @Override
        public boolean isFinished()
        {
            try {
                boolean finished = delegate.isFinished();
                if (finished) {
                    publishIfComplete();
                }
                return finished;
            }
            catch (RuntimeException | Error e) {
                cacheable = false;
                abortWriteSession();
                throw e;
            }
        }

        @Override
        public void close() throws IOException {
            // The engine may stop at isFinished() without polling the terminal null,
            // so a completed slice can publish here too; publishIfComplete is idempotent.
            publishIfComplete();
            if (!completionHandled) {
                abortWriteSession();
                if (cacheable && writeSession != null) {
                    log.debug("[SCENT] discarded incomplete slice {}", split.getCacheKey());
                }
            }
            delegate.close();
        }

        /**
         * The delegate reports finished only after every page was consumed, so the slice
         * is complete exactly when this succeeds.
         */
        private void publishIfComplete() {
            if (!completionHandled && delegate.isFinished()) {
                completionHandled = true;
                if (cacheable) {
                    try {
                        if (writeSession != null) {
                            writeSession.complete();
                            log.debug("[SCENT] published slice {}", split.getCacheKey());
                        }
                    }
                    catch (Exception e) {
                        log.warn("[SCENT] failed to publish slice {}", split.getCacheKey(), e);
                        abortWriteSession();
                    }
                }
            }
        }

        private void appendToStore(Page page) {
            if (!cacheable) {
                return;
            }
            try {
                if (writeSession != null) {
                    WriteResult result = writeSession.write(page);
                    if (result == WriteResult.CAP_EXCEEDED) {
                        cacheable = false;
                        writeSession = null;
                        log.debug("[SCENT] skipped oversized slice {}", split.getCacheKey());
                    }
                    else if (result == WriteResult.CLOSED) {
                        cacheable = false;
                        writeSession = null;
                        log.warn("[SCENT] slice write session was already closed for {}", split.getCacheKey());
                    }
                }
            }
            catch (Exception e) {
                log.warn("[SCENT] failed to write slice {}", split.getCacheKey(), e);
                cacheable = false;
                abortWriteSession();
            }
        }

        private void abortWriteSession() {
            if (writeSession != null) {
                try {
                    writeSession.abort();
                }
                catch (Exception e) {
                    log.warn("[SCENT] failed to clean up temporary Parquet slice {}", split.getCacheKey(), e);
                }
                writeSession = null;
            }
        }
    }
}
