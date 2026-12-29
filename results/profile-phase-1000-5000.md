# Parse-phase profile (`phase-1000-5000`)

One machine, synthetic dbt-duckdb projects. Numbers are **medians** over the listed rounds.
Do not treat them as a multi-machine or CI baseline.

## Versions

- Python 3.12.3
- Airflow 3.3.2
- Cosmos 1.16.0
- dbt-core 1.12.6
- orjson installed: yes
- platform: `Linux-6.12.120+-x86_64-with-glibc2.39`

## Phase breakdown (warm parse)

| models | variant | orjson | parse s | json_load s | manifest_file_read s | dbt_node_parse s | selection s | update_node_dependency s | task_construction s | dependency_wiring s | project_folder_hash s | cache_version_calc s | build_airflow_graph s | converter (parse+build) s | dagbag−converter s | tasks | cache | rounds |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| 1000 | dbt_ls_cache | false | 10.683 | 0.094 | 0.000 | 0.197 | 0.000 | 0.018 | 8.714 | 0.585 | 0.682 | 0.386 | 9.403 | 10.620 | 0.062 | 2000 | hit | 3 |
| 1000 | dbt_manifest | false | 11.534 | 0.200 | 1.255 | 0.344 | 0.000 | 0.018 | 7.783 | 0.603 | 0.459 | 0.000 | 8.515 | 11.480 | 0.055 | 2000 | n/a | 3 |
| 1000 | dbt_manifest | true | 10.189 | 0.112 | 0.643 | 0.216 | 0.000 | 0.018 | 8.065 | 0.620 | 0.327 | 0.000 | 8.730 | 10.120 | 0.069 | 2000 | n/a | 3 |
| 5000 | dbt_ls_cache | false | 62.626 | 1.120 | 0.000 | 1.063 | 0.000 | 0.103 | 42.258 | 13.636 | 3.747 | 1.813 | 56.133 | 62.390 | 0.238 | 10000 | hit | 3 |
| 5000 | dbt_manifest | false | 66.791 | 0.645 | 0.762 | 1.691 | 0.000 | 0.100 | 44.052 | 16.599 | 1.583 | 0.000 | 60.924 | 66.560 | 0.211 | 10000 | n/a | 3 |
| 5000 | dbt_manifest | true | 64.566 | 0.539 | 0.722 | 1.725 | 0.000 | 0.108 | 44.677 | 13.326 | 1.717 | 0.000 | 59.387 | 64.340 | 0.226 | 10000 | n/a | 3 |

## Isolated JSON parse (same inputs, outside DagBag)

| models | variant | orjson setting | manifest bytes | manifest std json s | manifest orjson s | ls lines | ls std json s | ls orjson s | rounds |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1000 | dbt_ls_cache | false | 8576631 | 0.1395 | 0.1319 | 3403 | 0.0461 | 0.0155 | 3 |
| 1000 | dbt_manifest | false | 8576631 | 0.1363 | 0.1109 | 3403 | 0.0341 | 0.0153 | 3 |
| 1000 | dbt_manifest | true | 8576631 | 0.1432 | 0.1185 | 3403 | 0.0337 | 0.0163 | 3 |
| 5000 | dbt_ls_cache | false | 40381864 | 0.6931 | 0.6883 | 17003 | 0.1729 | 0.0791 | 3 |
| 5000 | dbt_manifest | false | 40381864 | 0.7581 | 0.6173 | 17003 | 0.1961 | 0.0855 | 3 |
| 5000 | dbt_manifest | true | 40381864 | 0.9076 | 0.6227 | 17003 | 0.1896 | 0.0968 | 3 |

## Share of warm parse time (median)

JSON share uses the instrumented `json_load` phase inside Cosmos (true `json.loads` / `orjson.loads` only — not file I/O). For `DBT_MANIFEST`, `manifest_file_read` is separate (Airflow `ObjectStoragePath.open`). Rendering share is everything else in `parse_s`.

| models | variant | orjson | parse s | json_load s | json % of parse | non-JSON s | non-JSON % |
|---:|---|---|---:|---:|---:|---:|---:|
| 1000 | dbt_ls_cache | false | 10.683 | 0.094 | 0.9% | 10.589 | 99.1% |
| 1000 | dbt_manifest | false | 11.534 | 0.200 | 1.7% | 11.334 | 98.3% |
| 1000 | dbt_manifest | true | 10.189 | 0.112 | 1.1% | 10.077 | 98.9% |
| 5000 | dbt_ls_cache | false | 62.626 | 1.120 | 1.8% | 61.506 | 98.2% |
| 5000 | dbt_manifest | false | 66.791 | 0.645 | 1.0% | 66.145 | 99.0% |
| 5000 | dbt_manifest | true | 64.566 | 0.539 | 0.8% | 64.027 | 99.2% |

## Artifacts

- Raw JSONL: `results/raw-profile-phase-1000-5000.jsonl`
- cProfile dumps: `results/profiles/phase-1000-5000/`

Generated at 2026-12-29T19:24:14.040456+00:00.
