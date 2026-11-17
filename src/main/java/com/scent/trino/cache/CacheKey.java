package com.scent.trino.cache;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;

import io.airlift.slice.Slice;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Content-addressable identity of a cached slice: the table, the partition predicate that scopes
 * it, and the source content version. Two slices are the same cached unit only when all three
 * match. A version change rotates the key, which makes the stale entry unreachable instead of
 * needing an explicit invalidation (ADR-004).
 *
 * <p>The partition is keyed by column name (not ColumnHandle) so on-disk identity and in-memory
 * equality agree: column names are unique and deterministic within a table, whereas a generic
 * ColumnHandle.toString() is not guaranteed to be injective.
 */
public final class CacheKey {
    private final SchemaTableName table;
    private final TupleDomain<String> partition;
    private final String version;

    @JsonCreator
    public CacheKey(
            @JsonProperty("table") SchemaTableName table,
            @JsonProperty("partition") TupleDomain<String> partition,
            @JsonProperty("version") String version) {
        this.table = Objects.requireNonNull(table, "table is null");
        this.partition = Objects.requireNonNull(partition, "partition is null");
        this.version = version == null || version.isBlank() ? "none" : version;
    }

    /** Version defaults to none until ADR-007 freshness supplies a real value. */
    public static CacheKey of(SchemaTableName table, TupleDomain<String> partition) {
        return new CacheKey(table, partition, "none");
    }

    /**
     * Rebuilds a handle-keyed partition domain as a name-keyed one. Column names are unique and
     * deterministic within a table, so this is the canonical identity used for both equality and
     * the on-disk path.
     */
    public static TupleDomain<String> nameKeyed(TupleDomain<ColumnHandle> partition, Map<String, ColumnHandle> columnsByName) {
        if (partition.isAll() || partition.isNone()) {
            return partition.isNone() ? TupleDomain.none() : TupleDomain.all();
        }
        Map<ColumnHandle, String> nameByHandle = new HashMap<>();
        columnsByName.forEach((name, handle) -> nameByHandle.put(handle, name));
        Map<String, Domain> byName = new LinkedHashMap<>();
        partition.getDomains().orElse(Map.of()).forEach((handle, domain) -> {
            String name = nameByHandle.get(handle);
            if (name != null) {
                byName.put(name, domain);
            }
        });
        return TupleDomain.withColumnDomains(byName);
    }

    @JsonProperty
    public SchemaTableName getTable()
    {
        return table;
    }

    @JsonProperty
    public TupleDomain<String> getPartition()
    {
        return partition;
    }

    @JsonProperty
    public String getVersion()
    {
        return version;
    }

    /**
     * Filesystem-safe identity string, used for the parquet filename. Percent-encodes the
     * characters Hadoop's URI-based path handling rejects.
     */
    public String pathSegment()
    {
        return safe(table + "|" + canonicalPartition() + "|" + version);
    }

    /**
     * Shell-safe directory segment for the partition, sorted by column name for a deterministic
     * on-disk layout (ADR-013). Single-value domains render as col=value; anything else is hashed.
     * '=' is percent-encoded, so a value can never forge the '.'-joined column boundary. Identity
     * only — never parsed back.
     */
    public String canonicalPartition()
    {
        Map<String, Domain> domains = partition.getDomains().orElse(Map.of());
        if (domains.isEmpty()) {
            return partition.isNone() ? "none" : "all";
        }
        return domains.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(entry -> entry.getKey() + "=" + segmentFor(entry.getValue()))
                .collect(Collectors.joining("."));
    }

    private static String segmentFor(Domain domain)
    {
        if (!domain.isSingleValue()) {
            return sha256(domain.toString());
        }
        Object value = domain.getSingleValue();
        String rendered;
        if (value instanceof Slice slice) {
            rendered = slice.toStringUtf8();
        }
        else if (value instanceof Number || value instanceof Boolean) {
            rendered = value.toString();
        }
        else {
            rendered = sha256(domain.toString());
        }
        return safe(rendered);
    }

    /** Percent-encodes any char outside [A-Za-z0-9._-]. */
    private static String safe(String value)
    {
        StringBuilder out = new StringBuilder(value.length() + 8);
        for (int index = 0; index < value.length(); index++) {
            char c = value.charAt(index);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
                    || c == '.' || c == '_' || c == '-') {
                out.append(c);
            }
            else {
                out.append('%').append(String.format("%02X", (int) c));
            }
        }
        return out.toString();
    }

    private static String sha256(String value)
    {
        try {
            StringBuilder hex = new StringBuilder(64);
            for (byte b : MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8))) {
                hex.append(String.format("%02x", b));
            }
            return hex.toString();
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof CacheKey that)) {
            return false;
        }
        return table.equals(that.table) && partition.equals(that.partition) && version.equals(that.version);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(table, partition, version);
    }

    @Override
    public String toString()
    {
        return pathSegment();
    }
}
