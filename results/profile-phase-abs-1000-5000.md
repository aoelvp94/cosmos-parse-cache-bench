# Parse-phase profile (`phase-abs-1000-5000`)

One machine, synthetic dbt-duckdb projects. Numbers are **medians** over the listed rounds.
Do not treat them as a multi-machine or CI baseline.

When cProfile is enabled, absolute wall times are inflated (especially `task_construction` / `dependency_wiring`); use `--no-cprofile` for absolute phase seconds and keep a cProfile run for the top-function dumps.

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
| 1000 | dbt_ls_cache | false | 4.871 | 0.054 | 0.000 | 0.057 | 0.000 | 0.008 | 3.888 | 0.365 | 0.214 | 0.105 | 4.451 | 4.821 | 0.050 | 2000 | hit | 3 |
| 1000 | dbt_manifest | false | 5.478 | 0.151 | 0.459 | 0.067 | 0.000 | 0.008 | 4.045 | 0.408 | 0.150 | 0.000 | 4.479 | 5.452 | 0.028 | 2000 | n/a | 3 |
| 1000 | dbt_manifest | true | 4.691 | 0.122 | 0.460 | 0.089 | 0.000 | 0.019 | 3.200 | 0.501 | 0.107 | 0.000 | 3.721 | 4.638 | 0.024 | 2000 | n/a | 3 |
| 5000 | dbt_ls_cache | false | 34.635 | 0.550 | 0.000 | 0.654 | 0.000 | 0.053 | 19.379 | 12.276 | 0.980 | 0.494 | 31.955 | 34.490 | 0.128 | 10000 | hit | 3 |
| 5000 | dbt_manifest | false | 37.241 | 0.684 | 0.428 | 0.875 | 0.000 | 0.058 | 20.629 | 13.694 | 0.515 | 0.000 | 34.179 | 37.140 | 0.101 | 10000 | n/a | 3 |
| 5000 | dbt_manifest | true | 34.267 | 0.526 | 0.396 | 0.842 | 0.000 | 0.058 | 18.729 | 12.870 | 0.500 | 0.000 | 31.611 | 34.150 | 0.130 | 10000 | n/a | 3 |

## Isolated JSON parse (same inputs, outside DagBag)

| models | variant | orjson setting | manifest bytes | manifest std json s | manifest orjson s | ls lines | ls std json s | ls orjson s | rounds |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1000 | dbt_ls_cache | false | 8576593 | 0.1297 | 0.0994 | 3403 | 0.0351 | 0.0153 | 3 |
| 1000 | dbt_manifest | false | 8576593 | 0.1333 | 0.1155 | 3403 | 0.0340 | 0.0157 | 3 |
| 1000 | dbt_manifest | true | 8576593 | 0.1415 | 0.1235 | 3403 | 0.0330 | 0.0144 | 3 |
| 5000 | dbt_ls_cache | false | 40381744 | 0.7421 | 0.6128 | 17003 | 0.1783 | 0.0824 | 3 |
| 5000 | dbt_manifest | false | 40381744 | 0.7492 | 0.6172 | 17003 | 0.1818 | 0.0854 | 3 |
| 5000 | dbt_manifest | true | 40381744 | 0.7256 | 0.6118 | 17003 | 0.1876 | 0.0941 | 3 |

## Share of warm parse time (median)

JSON share uses the instrumented `json_load` phase inside Cosmos (true `json.loads` / `orjson.loads` only — not file I/O). For `DBT_MANIFEST`, `manifest_file_read` is separate (Airflow `ObjectStoragePath.open`). Rendering share is everything else in `parse_s`.

| models | variant | orjson | parse s | json_load s | json % of parse | non-JSON s | non-JSON % |
|---:|---|---|---:|---:|---:|---:|---:|
| 1000 | dbt_ls_cache | false | 4.871 | 0.054 | 1.1% | 4.817 | 98.9% |
| 1000 | dbt_manifest | false | 5.478 | 0.151 | 2.8% | 5.327 | 97.2% |
| 1000 | dbt_manifest | true | 4.691 | 0.122 | 2.6% | 4.569 | 97.4% |
| 5000 | dbt_ls_cache | false | 34.635 | 0.550 | 1.6% | 34.085 | 98.4% |
| 5000 | dbt_manifest | false | 37.241 | 0.684 | 1.8% | 36.557 | 98.2% |
| 5000 | dbt_manifest | true | 34.267 | 0.526 | 1.5% | 33.741 | 98.5% |

## Artifacts

- Raw JSONL: `results/raw-profile-phase-abs-1000-5000.jsonl`
- cProfile dumps: `results/profiles/phase-abs-1000-5000/`

Generated at 2026-12-29T20:09:22.565804+00:00.
