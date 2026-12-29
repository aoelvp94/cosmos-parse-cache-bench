# Parse-phase profile (`profile-smoke`)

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
| 100 | dbt_ls_cache | false | 1.232 | 0.008 | 0.000 | 0.033 | 0.000 | 0.002 | 0.959 | 0.049 | 0.096 | 0.044 | 1.017 | 1.218 | 0.014 | 200 | hit | 1 |
| 100 | dbt_manifest | false | 2.304 | 0.019 | 0.909 | 0.037 | 0.000 | 0.002 | 1.105 | 0.070 | 0.065 | 0.000 | 1.179 | 2.270 | 0.034 | 200 | n/a | 1 |
| 100 | dbt_manifest | true | 1.845 | 0.013 | 0.953 | 0.027 | 0.000 | 0.002 | 0.718 | 0.028 | 0.047 | 0.000 | 0.750 | 1.832 | 0.013 | 200 | n/a | 1 |

## Isolated JSON parse (same inputs, outside DagBag)

| models | variant | orjson setting | manifest bytes | manifest std json s | manifest orjson s | ls lines | ls std json s | ls orjson s | rounds |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 100 | dbt_ls_cache | false | 1415116 | 0.0177 | 0.0127 | 343 | 0.0035 | 0.0016 | 1 |
| 100 | dbt_manifest | false | 1415116 | 0.0169 | 0.0114 | 343 | 0.0029 | 0.0016 | 1 |
| 100 | dbt_manifest | true | 1415116 | 0.0389 | 0.0238 | 343 | 0.0035 | 0.0018 | 1 |

## Share of warm parse time (median)

JSON share uses the instrumented `json_load` phase inside Cosmos (manifest file load or per-line `json.loads` in `parse_dbt_ls_output`). Rendering share is everything else in `parse_s` (DbtNode build, selection, Airflow task/TaskGroup construction, dependency wiring, project hash / cache version, DagBag overhead).

| models | variant | orjson | parse s | json_load s | json % of parse | non-JSON s | non-JSON % |
|---:|---|---|---:|---:|---:|---:|---:|
| 100 | dbt_ls_cache | false | 1.232 | 0.008 | 0.6% | 1.224 | 99.4% |
| 100 | dbt_manifest | false | 2.304 | 0.019 | 0.8% | 2.285 | 99.2% |
| 100 | dbt_manifest | true | 1.845 | 0.013 | 0.7% | 1.832 | 99.3% |

## Artifacts

- Raw JSONL: `results/raw-profile-profile-smoke.jsonl`
- cProfile dumps: `results/profiles/profile-smoke/`

Generated at 2026-12-29T18:46:13.212225+00:00.
