from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.config import ROOT

OUT_DIR = ROOT / "benchmarks"


def _row(cells: list[Any]) -> str:
    return "| " + " | ".join(str(c) for c in cells) + " |"


def _table(headers: list[str], rows: list[list[Any]]) -> list[str]:
    return [_row(headers), _row(["---"] * len(headers)), *(_row(r) for r in rows)]


def _ok(flag: bool) -> str:
    return "PASS" if flag else "FAIL"


def render_markdown(results: dict[str, Any]) -> str:
    env = results["environment"]
    ing = results["ingestion"]
    local = results["shard_local"]
    cross = results["cross_shard"]
    fault = results["fault_tolerance"]
    lines: list[str] = ["# EventGrid Benchmark Results", ""]
    lines += [
        f"Generated {env['generated_at']} · profile `{env['profile']}` · PostgreSQL {env['postgres_version']} · "
        f"Python {env['python']} · {env['os']} · {env['cpu_count']} logical CPUs",
        "",
        "Row counts at benchmark time: "
        + ", ".join(f"`{k}` = {v:,}" for k, v in env["row_counts"].items()),
        "",
        "## 1. Parallel batch ingestion",
        "",
        f"{ing['records']:,} synthetic events per trial (seed 42, ~8% planted near-duplicates), "
        f"SHA-256 fingerprint + `pg_trgm` fuzzy dedup + `INSERT ... ON CONFLICT DO UPDATE`. "
        f"Sharded = both shards written concurrently by the ingestion coordinator; baseline = one monolithic node.",
        "",
    ]
    rows = []
    for t in ing["trials"]:
        rows.append([
            t["trial"],
            f"{t['sharded']['rows_per_sec']:,}",
            f"{t['baseline']['rows_per_sec']:,}",
            t["sharded"]["seconds"],
            t["baseline"]["seconds"],
            t["sharded"]["duplicates_merged"],
            t["replica_catchup_ms"],
        ])
    lines += _table(
        ["Trial", "Sharded rows/s", "Baseline rows/s", "Sharded s", "Baseline s", "Duplicates merged", "Replica catch-up ms"],
        rows,
    )
    lines += [
        "",
        f"**Median: sharded {ing['sharded_rows_per_sec_median']:,} rows/s vs baseline "
        f"{ing['baseline_rows_per_sec_median']:,} rows/s → {ing['speedup']}x.** "
        f"{ing['inserted']:,} unique events stored, {ing['duplicates_merged']:,} duplicates merged.",
        "",
        "## 2. Shard-local filtered query latency",
        "",
        f"{local['iterations']} iterations per target (prepared statement, warm cache).",
        "",
        "```sql",
        local["query"],
        "```",
        "",
    ]
    rows = []
    for region, targets in local["results"].items():
        for target, stats in targets.items():
            rows.append([region, target, stats["p50_ms"], stats["p95_ms"], stats["p99_ms"], stats["mean_ms"]])
    lines += _table(["Region", "Target", "P50 ms", "P95 ms", "P99 ms", "Mean ms"], rows)
    lines += ["", "### Partition pruning assertions (`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`)", ""]
    rows = [
        [c["mode"], c["region"], ", ".join(c["shards_scanned"]), c["pruned_shard"], c.get("subplans_removed", "-"), _ok(c["passed"])]
        for c in local["pruning"]
    ]
    lines += _table(["Mode", "Filter region", "Shards scanned", "Expected pruned", "Subplans removed", "Result"], rows)
    lines += ["", "## 3. Cross-shard GROUP BY aggregation", "", f"{cross['iterations']} iterations per target.", ""]
    rows = []
    for name, entry in cross["results"].items():
        rows.append([
            name,
            entry["sharded_coordinator"]["p50_ms"],
            entry["sharded_coordinator"]["p95_ms"],
            entry["baseline"]["p50_ms"],
            entry["baseline"]["p95_ms"],
            ", ".join(entry["shards_scanned"]),
        ])
    lines += _table(["Query", "Sharded P50 ms", "Sharded P95 ms", "Baseline P50 ms", "Baseline P95 ms", "Shards scanned"], rows)
    lines += ["", "Remote SQL pushed to each shard:", ""]
    for name, entry in cross["results"].items():
        lines.append(f"- `{name}`: `{entry['remote_sql'][0] if entry['remote_sql'] else 'n/a'}`")
    if results.get("remote_estimate"):
        re_data = results["remote_estimate"]
        lines += [
            "",
            "## 4. FDW `use_remote_estimate` comparison",
            "",
            f"{re_data['iterations']} iterations on coordinator (`true` vs `false`, restored to `true` after run).",
            "",
        ]
        rows = []
        true_res = re_data["results"].get("true", {})
        false_res = re_data["results"].get("false", {})
        for qname in true_res:
            t_s = true_res[qname]
            f_s = false_res.get(qname, {})
            rows.append([
                qname,
                t_s.get("p50_ms"),
                t_s.get("p95_ms"),
                f_s.get("p50_ms"),
                f_s.get("p95_ms"),
                ", ".join(f_s.get("shards_scanned", [])),
            ])
        lines += _table(
            ["Query", "remote_estimate=true P50 ms", "true P95 ms", "remote_estimate=false P50 ms", "false P95 ms", "Shards scanned (false)"],
            rows,
        )
    lines += ["", "## 5. Fault tolerance (`shard_intl` stopped)", ""]
    if fault.get("skipped"):
        lines.append("Skipped.")
    else:
        rows = []
        for phase in ("before", "during_outage", "after_restart"):
            for probe, outcome in fault[phase].items():
                detail = f"{outcome['rows']} rows" if outcome["ok"] else outcome["error"].split("\n")[0][:90]
                rows.append([phase, probe, "ok" if outcome["ok"] else "error", outcome["ms"], detail])
        lines += _table(["Phase", "Probe", "Outcome", "ms", "Detail"], rows)
        lines += ["", f"Stop took {fault['stop_ms']} ms, restart + ready took {fault['restart_ms']} ms.", ""]
        lines += _table(["Expectation", "Result"], [[k, _ok(v)] for k, v in fault["expectations"].items()])
    lines.append("")
    return "\n".join(lines)


def write_reports(results: dict[str, Any], out_dir: Path = OUT_DIR) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "results.json"
    md_path = out_dir / "results.md"
    json_path.write_text(json.dumps(results, indent=2, default=str), encoding="utf-8")
    md_path.write_text(render_markdown(results), encoding="utf-8")
    return json_path, md_path
