#!/usr/bin/env python3

import argparse
import json
import math
from datetime import datetime
from collections import Counter, defaultdict
from pathlib import Path


def percentile(values, p):
    if not values:
        return None
    values = sorted(values)
    idx = int(math.ceil(p * len(values))) - 1
    idx = max(0, min(idx, len(values) - 1))
    return values[idx]


def fmt_ms(value):
    if value is None:
        return "n/a"
    return f"{value:.2f} ms"


def fmt_unix_ms(value):
    if value is None:
        return "n/a"
    dt = datetime.fromtimestamp(value / 1000)
    return dt.isoformat(sep=" ", timespec="milliseconds")


def parse_jsonl(path):
    events = []
    bad_lines = 0
    with path.open("r", encoding="utf-8") as f:
        for line_no, raw in enumerate(f, 1):
            line = raw.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                bad_lines += 1
                continue
            obj["_line"] = line_no
            events.append(obj)
    return events, bad_lines


def summarize_run(run_id, events, top_sql=5):
    queries = [e for e in events if e.get("event_type") == "query"]
    retrieves = [e for e in events if e.get("event_type") == "retrieve"]
    context_start = [e for e in events if e.get("event_type") == "context_start"]
    context_end = [e for e in events if e.get("event_type") == "context_end"]
    run_start = next((e for e in events if e.get("event_type") == "run_start"), None)
    run_end = next((e for e in events if e.get("event_type") == "run_end"), None)

    cache_hits = None
    cache_misses = None
    cache_ratio = None
    effective_thread_usage = None

    query_durations = [
        e.get("db_query_duration_ms")
        for e in queries
        if isinstance(e.get("db_query_duration_ms"), (int, float))
    ]
    retrieve_orm = [
        e.get("orm_retrieve_duration_ms")
        for e in retrieves
        if isinstance(e.get("orm_retrieve_duration_ms"), (int, float))
    ]
    orm_overhead = [
        e.get("orm_overhead_ms")
        for e in retrieves
        if isinstance(e.get("orm_overhead_ms"), (int, float))
    ]

    total_io_idle_db_ms = sum(
        e.get("io_idle_db_ms", 0)
        for e in queries
        if isinstance(e.get("io_idle_db_ms"), (int, float))
    )
    total_queries = len(queries)
    total_retrieves = len(retrieves)

    if run_end:
        if isinstance(run_end.get("effective_thread_usage"), (int, float)):
            effective_thread_usage = float(run_end["effective_thread_usage"])
        if isinstance(run_end.get("cq_cache_hits"), (int, float)):
            cache_hits = int(run_end["cq_cache_hits"])
        if isinstance(run_end.get("cq_cache_misses"), (int, float)):
            cache_misses = int(run_end["cq_cache_misses"])
        if isinstance(run_end.get("cq_cache_hit_ratio"), (int, float)):
            cache_ratio = float(run_end["cq_cache_hit_ratio"])

    if cache_hits is None or cache_misses is None:
        context_cache_hits = sum(
            int(e.get("cq_cache_hits", 0))
            for e in context_end
            if isinstance(e.get("cq_cache_hits"), (int, float))
        )
        context_cache_misses = sum(
            int(e.get("cq_cache_misses", 0))
            for e in context_end
            if isinstance(e.get("cq_cache_misses"), (int, float))
        )
        if cache_hits is None and context_cache_hits > 0:
            cache_hits = context_cache_hits
        if cache_misses is None and context_cache_misses >= 0:
            cache_misses = context_cache_misses

    if cache_ratio is None and cache_hits is not None and cache_misses is not None:
        total_cache_lookups = cache_hits + cache_misses
        if total_cache_lookups > 0:
            cache_ratio = cache_hits / total_cache_lookups

    bad_timing = [
        e
        for e in events
        if isinstance(e.get("ts_start_unix_ms"), (int, float))
        and isinstance(e.get("ts_end_unix_ms"), (int, float))
        and e["ts_end_unix_ms"] < e["ts_start_unix_ms"]
    ]

    fp_counter = Counter()
    fp_sql = {}
    for q in queries:
        fp = q.get("sql_fingerprint")
        if fp:
            fp_counter[fp] += 1
            fp_sql.setdefault(fp, q.get("sql", ""))

    memory_values = [
        (e.get("jvm_heap_used_bytes"), e.get("process_rss_bytes"))
        for e in events
        if isinstance(e.get("jvm_heap_used_bytes"), (int, float))
        or isinstance(e.get("process_rss_bytes"), (int, float))
    ]
    jvm_heap_max = max(
        (m[0] for m in memory_values if isinstance(m[0], (int, float))), default=None
    )
    rss_max = max(
        (m[1] for m in memory_values if isinstance(m[1], (int, float))), default=None
    )

    print(f"Run: {run_id}")
    print(f"  Events: {len(events)}")
    print(f"  Contexts started: {len(context_start)}")
    print(f"  Contexts ended:   {len(context_end)}")
    print(f"  Queries:          {total_queries}")
    print(f"  Retrieves:        {total_retrieves}")
    print(f"  IO idle db total: {fmt_ms(total_io_idle_db_ms)}")

    if run_start and run_end:
        start_ts = run_start.get("ts_start_unix_ms")
        end_ts = run_end.get("ts_end_unix_ms")
        print(f"  Run start time:   {fmt_unix_ms(start_ts)}")
        print(f"  Run end time:     {fmt_unix_ms(end_ts)}")
        if (
            isinstance(start_ts, (int, float))
            and isinstance(end_ts, (int, float))
            and end_ts >= start_ts
        ):
            print(f"  Total run time:   {fmt_ms(end_ts - start_ts)}")

    if query_durations:
        print("  Query latency:")
        print(f"    p50={fmt_ms(percentile(query_durations, 0.50))}")
        print(f"    p95={fmt_ms(percentile(query_durations, 0.95))}")
        print(f"    max={fmt_ms(max(query_durations))}")

    if retrieve_orm:
        print("  ORM retrieve duration:")
        print(f"    p50={fmt_ms(percentile(retrieve_orm, 0.50))}")
        print(f"    p95={fmt_ms(percentile(retrieve_orm, 0.95))}")
        print(f"    max={fmt_ms(max(retrieve_orm))}")

    if orm_overhead:
        print("  ORM overhead:")
        print(f"    total={fmt_ms(sum(orm_overhead))}")
        print(f"    p50={fmt_ms(percentile(orm_overhead, 0.50))}")
        print(f"    p95={fmt_ms(percentile(orm_overhead, 0.95))}")
        print(f"    max={fmt_ms(max(orm_overhead))}")

    if jvm_heap_max is not None or rss_max is not None:
        print("  Memory:")
        if jvm_heap_max is not None:
            print(f"    jvm_heap_used_max_bytes={int(jvm_heap_max)}")
        if rss_max is not None:
            print(f"    process_rss_max_bytes={int(rss_max)}")

    if effective_thread_usage is not None:
        print(f"  Effective thread usage: {effective_thread_usage:.4f}")

    if cache_hits is not None or cache_misses is not None or cache_ratio is not None:
        print("  CQ cache:")
        if cache_hits is not None:
            print(f"    hits={cache_hits}")
        if cache_misses is not None:
            print(f"    misses={cache_misses}")
        if cache_ratio is not None:
            print(f"    hit_ratio={cache_ratio:.4f}")

    if bad_timing:
        print(
            f"  Warning: {len(bad_timing)} event(s) with ts_end_unix_ms < ts_start_unix_ms"
        )

    if fp_counter:
        print(f"  Top SQL fingerprints (top {top_sql}):")
        for fp, count in fp_counter.most_common(top_sql):
            sql = (fp_sql.get(fp) or "").strip().replace("\n", " ")
            if len(sql) > 140:
                sql = sql[:137] + "..."
            print(f"    {fp}: count={count} sql={sql}")


def main():
    parser = argparse.ArgumentParser(
        description="Simple parser for cql-on-omop profiler JSONL output"
    )
    parser.add_argument(
        "input",
        nargs="?",
        default="docs/profiler.txt",
        help="Path to profiler JSONL file",
    )
    parser.add_argument("--run-id", help="Optional run id filter")
    parser.add_argument(
        "--top-sql", type=int, default=5, help="Number of top SQL fingerprints to print"
    )
    args = parser.parse_args()

    path = Path(args.input)
    if not path.exists():
        raise SystemExit(f"Input file not found: {path}")

    events, bad_lines = parse_jsonl(path)
    if not events:
        raise SystemExit("No events found")

    runs = defaultdict(list)
    for event in events:
        run_id = event.get("run_id") or "<missing-run-id>"
        runs[run_id].append(event)

    selected_runs = [args.run_id] if args.run_id else sorted(runs.keys())

    for i, run_id in enumerate(selected_runs):
        if run_id not in runs:
            print(f"Run not found: {run_id}")
            continue
        if i > 0:
            print()
        summarize_run(run_id, runs[run_id], top_sql=args.top_sql)

    if bad_lines:
        print()
        print(f"Ignored malformed JSON lines: {bad_lines}")


if __name__ == "__main__":
    main()
