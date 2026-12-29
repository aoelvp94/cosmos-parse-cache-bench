# Draft: continuous parse/memory benchmarking for Cosmos (#868 / #1472)

**Status:** local draft only. Do **not** post to `astronomer/astronomer-cosmos` from this repo’s automation; paste manually if desired.

Related upstream issues:

- [#868 — Add continuous performance benchmarking to Cosmos](https://github.com/astronomer/astronomer-cosmos/issues/868)
- [#1472 — Extend Cosmos performance benchmark to analyse memory usage](https://github.com/astronomer/astronomer-cosmos/issues/1472)

Companion harness (this repository): [aoelvp94/cosmos-parse-cache-bench](https://github.com/aoelvp94/cosmos-parse-cache-bench).

---

## What Cosmos has today

Upstream already runs a performance job in
`.github/workflows/test-unprivileged.yml` (`Run-Performance-Tests`):

- Matrix: Airflow 2.11 / 3.0 × dbt 1.9 × `MODEL_COUNT` in `{1, 10, 50, 100, 500}`.
- Harness: `tests/perf/test_performance.py` + `dev/dags/performance_dag.py`.
- Workload: generate a linear chain of N models, `DagBag` load the example DAG, **`dag.test()`** (LocalExecutor task throughput), write `/tmp/performance_results.txt` (`NUM_MODELS`, `TIME`, `MODELS_PER_SECOND`).
- Scope: **task execution throughput**, not DAG-processor parse time, not LoadMode matrix, not cache hit/miss, not RSS.

#868 proposes wrapping that (or similar) with `pytest-benchmark` +
`github-action-benchmark`, and mentions DAG parsing for `DBT_LS` /
`DBT_MANIFEST` as a follow-up. #1472 asks to extend the same family of
benchmarks to **memory** (memray / psutil were discussed in comments).

Neither issue asks for a published “seconds by project size” docs table;
`optimize_rendering.rst` / `caching.rst` stay qualitative.

---

## What this bench adds (scoped claims)

Measured on **one machine** with **synthetic dbt-duckdb** projects (staging /
intermediate / marts + unique/not_null tests → **2N Airflow tasks**). Not a
multi-machine or CI baseline.

| Signal | How |
|---|---|
| Parse wall time per `LoadMode` × size × cold/warm | Fresh-process `DagBag` (`scripts/bench.py`) |
| `dbt ls` call count | Counting shim around the dbt executable |
| `dbt ls` cache hit/miss | Cosmos “Cache hit/miss” log lines |
| Peak RSS (Airflow process + dbt child) | `resource.getrusage` |
| Phase profile (JSON vs rendering) | `scripts/profile_parse.py` (timers + optional cProfile) |

Example medians from an earlier run on a different box are in
`results/summary-all.md` (Airflow 3.3.2, Cosmos 1.16.0, dbt-core 1.12.6). On
that machine, at 5000 models: cold `DBT_LS` ~58 s; warm `dbt_ls_cache` ~13.1 s;
`DBT_MANIFEST` ~13.5 s — and neither warm path runs `dbt ls`.

### Phase profile (this VM; absolute times without cProfile)

Machine: 4× Xeon vCPU, ~16 GiB RAM, Linux 6.12, Python 3.12.3, Airflow 3.3.2,
Cosmos 1.16.0, dbt-core 1.12.6. Tag `phase-abs-1000-5000`, **n=3** rounds,
`--no-cprofile`. Full tables: `results/profile-phase-abs-1000-5000.md`.

Warm parse medians:

| models | variant | parse s | json_load s | json % | task_construction s | dependency_wiring s | project_folder_hash s |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1000 | dbt_ls_cache | 4.87 | 0.05 | 1.1% | 3.89 | 0.37 | 0.21 |
| 1000 | dbt_manifest | 5.48 | 0.15 | 2.8% | 4.05 | 0.41 | 0.15 |
| 5000 | dbt_ls_cache | 34.64 | 0.55 | 1.6% | 19.38 | 12.28 | 0.98 |
| 5000 | dbt_manifest | 37.24 | 0.68 | 1.8% | 20.63 | 13.69 | 0.52 |

Isolated JSON (same inputs, outside `DagBag`), n=5000 median: ~0.74 s stdlib
`json.loads` for a ~40 MB manifest; ~0.18 s for 17003 `dbt ls` JSON lines
(~0.08 s with orjson). Cosmos’ `enable_orjson_parser` only affects the
manifest loader and does not change the conclusion: JSON is a few percent of
warm parse time.

cProfile (separate run, tag `phase-1000-5000`) shows the same shape with
inflated absolute times: almost all remaining time is
`cosmos.airflow.graph.build_airflow_graph` → `generate_task_or_group` /
operator `__init__` / `apply_defaults`, then
`create_airflow_task_dependencies` → Airflow `set_downstream` /
`DAG.__hash__` / `task_ids`. A Rust/orjson JSON parser cannot move that needle.

### Follow-up: dependency wiring is an Airflow O(E·N) bug

Isolated further in `drafts/dependency-wiring-issue.md`. Root cause: Task SDK
`DAGNode._set_relatives` builds `set[DAG]`, and `DAG.__hash__` includes
`task_ids` (`list(task_dict)`). Local identity-check patch:
`patches/airflow-sdk-set-relatives-identity-dag.patch`. On this VM, warm
`dbt_ls_cache` at 5000 models: `dependency_wiring` 11.64 s → 0.28 s; total
warm parse 33.66 s → 20.28 s; identical `tasks_sha` / `edges_sha`. Fix belongs
in **Apache Airflow**, not Cosmos.

---

## How it could plug into Cosmos CI

Keep the existing `dag.test()` throughput job. Add a **parse-focused** job
alongside it (still unprivileged):

1. **Fixture:** reuse `tests/perf` project generation (or a compact staging/
   marts shape) at a small CI size (e.g. 100 and 500 models) plus an optional
   nightly/manual job at 1000+.
2. **Metrics (one JSON line per process, like this harness):**
   - `parse_s` via `DagBag` on a single `DbtDag` file
   - `LoadMode`: at least `DBT_LS` (cold/warm cache) and `DBT_MANIFEST`
   - `dbt_ls_calls`, cache hit/miss
   - `rss_peak_mb` (addresses #1472 for the **parser** process; task-time
     memory remains a separate `dag.test()` / memray track)
3. **Optional phase timers** behind a flag (monkeypatch or Cosmos’ existing
   “Cosmos performance …” log lines) so regressions attribute to graph load vs
   Airflow graph build.
4. **Publishing:** `pytest-benchmark` + `github-action-benchmark` as #868
   suggested, or upload JSON artifacts and diff medians with a small alert
   threshold. Parse jobs should set `AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT` high
   enough for cold `DBT_LS` at the chosen size.

This bench repo is a portable prototype of (2)–(3); it is not a replacement
for in-tree CI, but the env/matrix and JSON schema can be copied.

---

## Draft comment (for Aldo to paste on #868 and/or #1472)

> Sharing a local parse-time / cache / RSS harness that may help with the
> parse-focused follow-up on #868 and the memory angle on #1472 — happy to
> adapt it in-tree if useful. Not proposing any docs table; claims below are
> **one machine + synthetic dbt-duckdb projects** only.
>
> **What Cosmos CI measures today:** `tests/perf/test_performance.py` times
> `dag.test()` throughput for a linear N-model project (up to 500 models in
> `test-unprivileged.yml`). That is execution throughput, not DAG-processor
> parse time, and it does not vary `LoadMode` or report cache hit/miss / RSS.
>
> **What we measured instead:** fresh-process `DagBag` import of a `DbtDag`
> across `DBT_LS` (cache off / partial-parse only / default ls cache),
> `DBT_MANIFEST`, and `DBT_LS_FILE`, with cold/warm, `dbt ls` call counts,
> cache hit/miss, and peak RSS. On one earlier box (Airflow 3.3.2, Cosmos
> 1.16.0, dbt-core 1.12.6), median warm `dbt_ls_cache` at 5000 models was
> ~13 s vs ~58 s cold — and the warm path runs **0** `dbt ls`, same as
> manifest. So the remaining seconds are Cosmos/Airflow rendering, not dbt.
>
> **Phase profile (second machine, 4 vCPU, n=3, no cProfile):** at 5000
> models, warm `dbt_ls_cache` median parse was ~34.6 s, of which
> `json.loads` was ~0.55 s (**~1.6%**). Task/TaskGroup construction was
> ~19.4 s and dependency wiring ~12.3 s. Isolated parse of the same ls JSON
> lines was ~0.18 s stdlib / ~0.08 s orjson. A faster/Rust JSON parser would
> not fix the warm-parse cliff; cProfile points at
> `build_airflow_graph` / operator init / `set_downstream` + `DAG.__hash__`.
>
> **Fit to the issues:** this is closer to #868’s “benchmark DAG parsing for
> LoadMode.DBT_LS / DBT_MANIFEST” note, and the RSS column is a small step
> toward #1472 for **parse** memory (task-time memray/psutil still needed for
> the existing throughput test). Prototype:
> https://github.com/aoelvp94/cosmos-parse-cache-bench — happy to discuss
> folding a slim version into `tests/perf` + the unprivileged workflow.

---

## Out of scope for that comment

- Opening PRs or issues on `astronomer/astronomer-cosmos` from this work.
- Claiming multi-machine baselines or shipping a docs performance table.
- Treating cProfile-inflated absolute times as comparable to unprofiled
  `bench.py` numbers (use `--no-cprofile` for phase seconds; keep cProfile
  for top-function attribution).
