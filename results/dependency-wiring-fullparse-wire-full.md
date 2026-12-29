# Full DagBag before/after Airflow wiring patch (`wire-full`)

Warm `dbt_ls_cache` only, `--no-cprofile`, synthetic dbt-duckdb, one machine. Patch: `patches/airflow-sdk-set-relatives-identity-dag.patch`.

- Python 3.12.3, Airflow 3.3.2, Cosmos 1.16.0
- platform: `Linux-6.12.120+-x86_64-with-glibc2.39`

## Warm parse medians

| models | patched | parse s | dependency_wiring s | task_construction s | tasks | edges | cache | rounds |
|---:|---|---:|---:|---:|---:|---:|---|---:|
| 1000 | false | 3.872 | 0.379 | 3.073 | 2000 | 3130 | hit | 3 |
| 1000 | true | 3.595 | 0.058 | 3.125 | 2000 | 3130 | hit | 3 |
| 5000 | false | 33.656 | 11.638 | 18.949 | 10000 | 15628 | hit | 3 |
| 5000 | true | 20.277 | 0.282 | 17.171 | 10000 | 15628 | hit | 3 |

## DAG identity (warm, first round fingerprints)

| models | same tasks_sha | same edges_sha | before sha | after sha |
|---:|---|---|---|---|
| 1000 | True | True | 2919d759c396/231f0ddf902a | 2919d759c396/231f0ddf902a |
| 5000 | True | True | 47d39fbf2b4a/08de0fb57c1c | 47d39fbf2b4a/08de0fb57c1c |

Generated at 2026-12-29T20:52:59.430104+00:00.

