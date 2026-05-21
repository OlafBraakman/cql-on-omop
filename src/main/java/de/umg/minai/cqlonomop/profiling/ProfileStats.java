package de.umg.minai.cqlonomop.profiling;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.opencds.cqf.cql.engine.execution.CqlEngine;

import java.io.BufferedWriter;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.lang.reflect.Field;

public final class ProfileStats implements AutoCloseable {

    private static final String SCHEMA_VERSION = "1.0";

    private static final List<String> FIELD_ORDER = List.of(
            "schema_version",
            "event_type",
            "run_id",
            "ts_start_unix_ms",
            "ts_end_unix_ms",
            "duration_ms",
            "thread_id",
            "context_id",
            "retrieve_id",
            "success",
            "error",
            "configured_thread_count",
            "query_count",
            "io_idle_db_ms",
            "db_query_duration_ms",
            "db_query_duration_ms_p50",
            "db_query_duration_ms_p95",
            "db_query_duration_ms_max",
            "orm_retrieve_duration_ms",
            "orm_overhead_ms",
            "jvm_heap_used_bytes",
            "process_rss_bytes",
            "effective_thread_usage",
            "cq_cache_hits",
            "cq_cache_misses",
            "cq_cache_hit_ratio",
            "sql",
            "sql_fingerprint"
    );

    private static final AtomicLong RUN_SEQUENCE = new AtomicLong(0);

    private static volatile ProfileStats active = null;

    private final String runId;

    private final Integer configuredThreadCount;

    private final BufferedWriter writer;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private final AtomicLong contextSequence = new AtomicLong(0);

    private final AtomicLong retrieveSequence = new AtomicLong(0);

    private final LongAdder totalQueryCount = new LongAdder();

    private final LongAdder totalDbIdleMs = new LongAdder();

    private final LongAdder totalContextActiveMs = new LongAdder();

    private final LongAdder totalCacheHits = new LongAdder();

    private final LongAdder totalCacheMisses = new LongAdder();

    private final ConcurrentLinkedQueue<Long> runQueryDurations = new ConcurrentLinkedQueue<>();

    private final long runStartMs;

    private volatile boolean closed = false;

    private static final ThreadLocal<ContextState> CURRENT_CONTEXT = new ThreadLocal<>();

    private static final ThreadLocal<Deque<RetrieveState>> CURRENT_RETRIEVE_STACK =
            ThreadLocal.withInitial(ArrayDeque::new);

    private ProfileStats(final Path file,
                         final Integer configuredThreadCount) throws IOException {
        this.runId = String.format("run-%d-%d", Instant.now().toEpochMilli(), RUN_SEQUENCE.incrementAndGet());
        this.configuredThreadCount = configuredThreadCount;
        this.writer = Files.newBufferedWriter(
                file,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE
        );
        this.runStartMs = nowMs();
        writeEvent(baseEvent("run_start")
                .with("ts_start_unix_ms", this.runStartMs)
                .with("ts_end_unix_ms", this.runStartMs)
                .with("duration_ms", 0L)
                .with("thread_id", Thread.currentThread().getId())
                .with("configured_thread_count", this.configuredThreadCount)
                .with("jvm_heap_used_bytes", currentHeapUsedBytes())
                .with("process_rss_bytes", currentProcessRssBytes()));
    }

    public static synchronized ProfileStats start(final Path file,
                                                  final Integer configuredThreadCount) {
        if (active != null) {
            throw new IllegalStateException("Profile stats are already active");
        }
        try {
            active = new ProfileStats(file, configuredThreadCount);
            return active;
        } catch (IOException e) {
            throw new RuntimeException(String.format("Failed to create profiling stats file '%s': %s", file, e), e);
        }
    }

    public static ProfileStats current() {
        return active;
    }

    public static ContextScope openContext(final Object contextObject) {
        final var profiler = current();
        if (profiler == null) {
            return ContextScope.noop();
        }
        return profiler.openContextInternal(contextObject);
    }

    public static RetrieveScope openRetrieve(final String dataType,
                                             final String contextPath,
                                             final String codePath) {
        final var profiler = current();
        if (profiler == null) {
            return RetrieveScope.noop();
        }
        return profiler.openRetrieveInternal(dataType, contextPath, codePath);
    }

    public static void recordJdbcQuery(final String sql,
                                       final long startMs,
                                       final long endMs,
                                       final long durationMs,
                                       final boolean success,
                                       final String error) {
        final var profiler = current();
        if (profiler != null) {
            profiler.recordJdbcQueryInternal(sql, startMs, endMs, durationMs, success, error);
        }
    }

    public static void installCacheInstrumentation(final CqlEngine engine) {
        final var profiler = current();
        if (profiler != null) {
            profiler.installCacheInstrumentationInternal(engine);
        }
    }

    public static void recordCacheLookup(final boolean hit) {
        final var profiler = current();
        if (profiler != null) {
            profiler.recordCacheLookupInternal(hit);
        }
    }

    public static void recordRetrieveBatchScan(final String shapeKey,
                                               final long rowCount) {
        final var profiler = current();
        if (profiler != null) {
            profiler.recordRetrieveBatchScanInternal(shapeKey, rowCount);
        }
    }

    public static void recordRetrieveBatchFallback(final String shapeKey,
                                                   final String reason) {
        final var profiler = current();
        if (profiler != null) {
            profiler.recordRetrieveBatchFallbackInternal(shapeKey, reason);
        }
    }

    public void logRunEnd(final boolean success) {
        final long endMs = nowMs();
        final long durationMs = Math.max(0L, endMs - this.runStartMs);
        final List<Long> durations = sortedDurations(this.runQueryDurations);
        final Double effectiveThreadUsage = this.configuredThreadCount != null
                && this.configuredThreadCount > 0
                && durationMs > 0
                ? ((double) this.totalContextActiveMs.sum()) / ((double) durationMs * this.configuredThreadCount)
                : null;

        writeEvent(baseEvent("run_end")
                .with("ts_start_unix_ms", this.runStartMs)
                .with("ts_end_unix_ms", endMs)
                .with("duration_ms", durationMs)
                .with("thread_id", Thread.currentThread().getId())
                .with("success", success)
                .with("configured_thread_count", this.configuredThreadCount)
                .with("query_count", this.totalQueryCount.sum())
                .with("io_idle_db_ms", this.totalDbIdleMs.sum())
                .with("db_query_duration_ms_p50", percentile(durations, 0.50))
                .with("db_query_duration_ms_p95", percentile(durations, 0.95))
                .with("db_query_duration_ms_max", max(durations))
                .with("jvm_heap_used_bytes", currentHeapUsedBytes())
                .with("process_rss_bytes", currentProcessRssBytes())
                .with("cq_cache_hits", this.totalCacheHits.sum())
                .with("cq_cache_misses", this.totalCacheMisses.sum())
                .with("cq_cache_hit_ratio", ratio(this.totalCacheHits.sum(), this.totalCacheMisses.sum()))
                .with("effective_thread_usage", effectiveThreadUsage));
    }

    @Override
    public synchronized void close() {
        if (this.closed) {
            return;
        }
        this.closed = true;
        try {
            this.writer.flush();
            this.writer.close();
        } catch (IOException e) {
            throw new RuntimeException(String.format("Failed to close profiling stats file: %s", e), e);
        } finally {
            active = null;
            CURRENT_CONTEXT.remove();
            CURRENT_RETRIEVE_STACK.remove();
        }
    }

    private ContextScope openContextInternal(final Object contextObject) {
        final long startMs = nowMs();
        final var contextId = String.format("ctx-%d", this.contextSequence.incrementAndGet());
        final var state = new ContextState(contextId, startMs);
        CURRENT_CONTEXT.set(state);
        writeEvent(baseEvent("context_start")
                .with("ts_start_unix_ms", startMs)
                .with("ts_end_unix_ms", startMs)
                .with("duration_ms", 0L)
                .with("thread_id", Thread.currentThread().getId())
                .with("context_id", contextId)
                .with("success", true)
                .with("configured_thread_count", this.configuredThreadCount)
                .with("jvm_heap_used_bytes", currentHeapUsedBytes())
                .with("process_rss_bytes", currentProcessRssBytes()));
        return new ContextScope(this, state, contextObject == null ? "null" : contextObject.getClass().getSimpleName());
    }

    private RetrieveScope openRetrieveInternal(final String dataType,
                                               final String contextPath,
                                               final String codePath) {
        final long startMs = nowMs();
        final var retrieveId = String.format("ret-%d", this.retrieveSequence.incrementAndGet());
        final var state = new RetrieveState(retrieveId, startMs, dataType, contextPath, codePath);
        CURRENT_RETRIEVE_STACK.get().push(state);
        return new RetrieveScope(this, state);
    }

    private void recordJdbcQueryInternal(final String sql,
                                         final long startMs,
                                         final long endMs,
                                         final long durationMs,
                                         final boolean success,
                                         final String error) {
        final var context = CURRENT_CONTEXT.get();
        if (context != null) {
            context.queryDurations.add(durationMs);
            context.queryCount.increment();
            context.ioIdleDbMs.add(durationMs);
        }
        this.runQueryDurations.add(durationMs);
        this.totalQueryCount.increment();
        this.totalDbIdleMs.add(durationMs);

        final var stack = CURRENT_RETRIEVE_STACK.get();
        final var retrieve = stack.isEmpty() ? null : stack.peek();
        if (retrieve != null) {
            retrieve.jdbcDurationMs.add(durationMs);
        }

        writeEvent(baseEvent("query")
                .with("ts_start_unix_ms", startMs)
                .with("ts_end_unix_ms", endMs)
                .with("duration_ms", durationMs)
                .with("thread_id", Thread.currentThread().getId())
                .with("context_id", context == null ? null : context.contextId)
                .with("retrieve_id", retrieve == null ? null : retrieve.retrieveId)
                .with("success", success)
                .with("error", error)
                .with("configured_thread_count", this.configuredThreadCount)
                .with("query_count", 1L)
                .with("io_idle_db_ms", durationMs)
                .with("db_query_duration_ms", durationMs)
                .with("sql", sql)
                .with("sql_fingerprint", fingerprint(sql)));
    }

    private void closeContext(final ContextState state,
                              final boolean success,
                              final String error) {
        final long endMs = nowMs();
        final long durationMs = Math.max(0L, endMs - state.startMs);
        this.totalContextActiveMs.add(durationMs);
        final List<Long> durations = sortedDurations(state.queryDurations);

        writeEvent(baseEvent("context_end")
                .with("ts_start_unix_ms", state.startMs)
                .with("ts_end_unix_ms", endMs)
                .with("duration_ms", durationMs)
                .with("thread_id", Thread.currentThread().getId())
                .with("context_id", state.contextId)
                .with("success", success)
                .with("error", error)
                .with("configured_thread_count", this.configuredThreadCount)
                .with("query_count", state.queryCount.sum())
                .with("io_idle_db_ms", state.ioIdleDbMs.sum())
                .with("db_query_duration_ms_p50", percentile(durations, 0.50))
                .with("db_query_duration_ms_p95", percentile(durations, 0.95))
                .with("db_query_duration_ms_max", max(durations))
                .with("jvm_heap_used_bytes", currentHeapUsedBytes())
                .with("process_rss_bytes", currentProcessRssBytes())
                .with("cq_cache_hits", state.cacheHits.sum())
                .with("cq_cache_misses", state.cacheMisses.sum())
                .with("cq_cache_hit_ratio", ratio(state.cacheHits.sum(), state.cacheMisses.sum())));

        CURRENT_CONTEXT.remove();
        CURRENT_RETRIEVE_STACK.remove();
    }

    private void closeRetrieve(final RetrieveState state,
                               final boolean success,
                               final String error) {
        final long endMs = nowMs();
        final long durationMs = Math.max(0L, endMs - state.startMs);
        final long jdbcDurationMs = state.jdbcDurationMs.sum();
        final long ormOverheadMs = Math.max(0L, durationMs - jdbcDurationMs);

        final var stack = CURRENT_RETRIEVE_STACK.get();
        if (!stack.isEmpty() && stack.peek() == state) {
            stack.pop();
        } else {
            stack.remove(state);
        }

        writeEvent(baseEvent("retrieve")
                .with("ts_start_unix_ms", state.startMs)
                .with("ts_end_unix_ms", endMs)
                .with("duration_ms", durationMs)
                .with("thread_id", Thread.currentThread().getId())
                .with("context_id", CURRENT_CONTEXT.get() == null ? null : CURRENT_CONTEXT.get().contextId)
                .with("retrieve_id", state.retrieveId)
                .with("success", success)
                .with("error", error)
                .with("configured_thread_count", this.configuredThreadCount)
                .with("io_idle_db_ms", jdbcDurationMs)
                .with("orm_retrieve_duration_ms", durationMs)
                .with("orm_overhead_ms", ormOverheadMs));
    }

    private void recordCacheLookupInternal(final boolean hit) {
        final var context = CURRENT_CONTEXT.get();
        if (hit) {
            this.totalCacheHits.increment();
            if (context != null) {
                context.cacheHits.increment();
            }
        } else {
            this.totalCacheMisses.increment();
            if (context != null) {
                context.cacheMisses.increment();
            }
        }
    }

    private void installCacheInstrumentationInternal(final CqlEngine engine) {
        try {
            final Field stateField = CqlEngine.class.getDeclaredField("state");
            stateField.setAccessible(true);
            final Object state = stateField.get(engine);

            final Field cacheField = state.getClass().getDeclaredField("cache");
            cacheField.setAccessible(true);
            final Object cacheObject = cacheField.get(state);
            if (cacheObject instanceof CountingCache) {
                return;
            }

            final var replacement = CountingCache.fromCache((org.opencds.cqf.cql.engine.execution.Cache) cacheObject);
            cacheField.set(state, replacement);
        } catch (Exception e) {
            throw new RuntimeException(String.format("Failed to install cache instrumentation: %s", e), e);
        }
    }

    private void recordRetrieveBatchScanInternal(final String shapeKey,
                                                 final long rowCount) {
        writeEvent(baseEvent("retrieve_batch_scan")
                .with("ts_start_unix_ms", nowMs())
                .with("ts_end_unix_ms", nowMs())
                .with("duration_ms", 0L)
                .with("thread_id", Thread.currentThread().getId())
                .with("context_id", CURRENT_CONTEXT.get() == null ? null : CURRENT_CONTEXT.get().contextId)
                .with("success", true)
                .with("configured_thread_count", this.configuredThreadCount)
                .with("query_count", rowCount)
                .with("error", shapeKey));
    }

    private void recordRetrieveBatchFallbackInternal(final String shapeKey,
                                                     final String reason) {
        writeEvent(baseEvent("retrieve_batch_fallback")
                .with("ts_start_unix_ms", nowMs())
                .with("ts_end_unix_ms", nowMs())
                .with("duration_ms", 0L)
                .with("thread_id", Thread.currentThread().getId())
                .with("context_id", CURRENT_CONTEXT.get() == null ? null : CURRENT_CONTEXT.get().contextId)
                .with("success", false)
                .with("configured_thread_count", this.configuredThreadCount)
                .with("error", String.format("shape=%s reason=%s", shapeKey, reason)));
    }

    private synchronized void writeEvent(final EventBuilder builder) {
        if (this.closed) {
            throw new IllegalStateException("Profiling event after logger close");
        }
        try {
            this.writer.write(this.objectMapper.writeValueAsString(builder.build()));
            this.writer.newLine();
            this.writer.flush();
        } catch (IOException e) {
            throw new RuntimeException(String.format("Failed writing profile stats event: %s", e), e);
        }
    }

    private EventBuilder baseEvent(final String eventType) {
        final var event = new LinkedHashMap<String, Object>();
        FIELD_ORDER.forEach(key -> event.put(key, null));
        event.put("schema_version", SCHEMA_VERSION);
        event.put("event_type", eventType);
        event.put("run_id", this.runId);
        return new EventBuilder(event);
    }

    private static long nowMs() {
        return System.currentTimeMillis();
    }

    private static long currentHeapUsedBytes() {
        final var heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        return heap.getUsed();
    }

    private static Long currentProcessRssBytes() {
        final var statusPath = Path.of("/proc/self/status");
        if (!Files.exists(statusPath)) {
            return null;
        }
        try {
            for (String line : Files.readAllLines(statusPath, StandardCharsets.UTF_8)) {
                if (line.startsWith("VmRSS:")) {
                    final var parts = line.trim().split("\\s+");
                    if (parts.length >= 2) {
                        return Long.parseLong(parts[1]) * 1024L;
                    }
                }
            }
            return null;
        } catch (IOException | NumberFormatException e) {
            return null;
        }
    }

    private static List<Long> sortedDurations(final Iterable<Long> durations) {
        final var list = new ArrayList<Long>();
        durations.forEach(list::add);
        list.sort(Comparator.naturalOrder());
        return list;
    }

    private static Long percentile(final List<Long> sortedValues,
                                   final double percentile) {
        if (sortedValues.isEmpty()) {
            return null;
        }
        final int index = (int) Math.ceil(percentile * sortedValues.size()) - 1;
        final int boundedIndex = Math.min(sortedValues.size() - 1, Math.max(0, index));
        return sortedValues.get(boundedIndex);
    }

    private static Long max(final List<Long> sortedValues) {
        if (sortedValues.isEmpty()) {
            return null;
        }
        return sortedValues.get(sortedValues.size() - 1);
    }

    private static Double ratio(final long hits,
                                final long misses) {
        final long total = hits + misses;
        if (total == 0) {
            return null;
        }
        return ((double) hits) / total;
    }

    private static String fingerprint(final String sql) {
        if (sql == null || sql.isBlank()) {
            return null;
        }
        final var normalized = sql
                .replaceAll("'([^']|'')*'", "?")
                .replaceAll("\\b\\d+\\b", "?")
                .replaceAll("\\s+", " ")
                .trim()
                .toLowerCase(Locale.ROOT);
        try {
            final MessageDigest digest = MessageDigest.getInstance("SHA-256");
            final byte[] hash = digest.digest(normalized.getBytes(StandardCharsets.UTF_8));
            final var result = new StringBuilder(16);
            for (int i = 0; i < 8; i++) {
                result.append(String.format("%02x", hash[i]));
            }
            return result.toString();
        } catch (NoSuchAlgorithmException e) {
            return Integer.toHexString(normalized.hashCode());
        }
    }

    public static final class ContextScope implements AutoCloseable {

        private static final ContextScope NOOP = new ContextScope(null, null, null);

        private final ProfileStats owner;

        private final ContextState state;

        private final String contextType;

        private ContextScope(final ProfileStats owner,
                             final ContextState state,
                             final String contextType) {
            this.owner = owner;
            this.state = state;
            this.contextType = contextType;
        }

        public static ContextScope noop() {
            return NOOP;
        }

        @Override
        public void close() {
            if (this.owner != null && this.state != null) {
                this.owner.closeContext(this.state, true, null);
            }
        }

        public void closeWithError(final Exception exception) {
            if (this.owner != null && this.state != null) {
                this.owner.closeContext(this.state, false, String.format("%s", exception));
            }
        }
    }

    public static final class RetrieveScope implements AutoCloseable {

        private static final RetrieveScope NOOP = new RetrieveScope(null, null);

        private final ProfileStats owner;

        private final RetrieveState state;

        private RetrieveScope(final ProfileStats owner,
                              final RetrieveState state) {
            this.owner = owner;
            this.state = state;
        }

        public static RetrieveScope noop() {
            return NOOP;
        }

        @Override
        public void close() {
            if (this.owner != null && this.state != null) {
                this.owner.closeRetrieve(this.state, true, null);
            }
        }

        public void closeWithError(final Exception exception) {
            if (this.owner != null && this.state != null) {
                this.owner.closeRetrieve(this.state, false, String.format("%s", exception));
            }
        }
    }

    private record EventBuilder(Map<String, Object> event) {

        EventBuilder with(final String key,
                          final Object value) {
            this.event.put(key, value);
            return this;
        }

        Map<String, Object> build() {
            return this.event;
        }
    }

    private static final class ContextState {

        private final String contextId;

        private final long startMs;

        private final LongAdder queryCount = new LongAdder();

        private final LongAdder ioIdleDbMs = new LongAdder();

        private final LongAdder cacheHits = new LongAdder();

        private final LongAdder cacheMisses = new LongAdder();

        private final ConcurrentLinkedQueue<Long> queryDurations = new ConcurrentLinkedQueue<>();

        private ContextState(final String contextId,
                             final long startMs) {
            this.contextId = contextId;
            this.startMs = startMs;
        }
    }

    private static final class RetrieveState {

        private final String retrieveId;

        private final long startMs;

        private final String dataType;

        private final String contextPath;

        private final String codePath;

        private final LongAdder jdbcDurationMs = new LongAdder();

        private RetrieveState(final String retrieveId,
                              final long startMs,
                              final String dataType,
                              final String contextPath,
                              final String codePath) {
            this.retrieveId = retrieveId;
            this.startMs = startMs;
            this.dataType = dataType;
            this.contextPath = contextPath;
            this.codePath = codePath;
        }
    }
}
