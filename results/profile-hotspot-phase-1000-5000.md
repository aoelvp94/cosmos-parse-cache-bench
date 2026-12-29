# Hotspot experiments at n=5000 (`phase-1000-5000`)

Local only. Measured on this machine with the same synthetic project. These are not proposed upstream patches — just before/after probes.

dbt_parse_s (manifest build, out of band): 96.75; shape={'models': 5000, 'staging': 2000, 'intermediate': 1750, 'marts': 1250, 'sources': 2000, 'tests': 10000, 'ref_edges': 10628}

## A. `[cosmos] enable_dag_versioning` on vs off (`dbt_ls_cache`)

Folder hashing still runs for the dbt ls cache version check; this flag only skips appending the project hash to `dag.doc_md`.

| enable_dag_versioning | phase | parse s | project_folder_hash s | task_construction s | json_load s | cache |
|---|---|---:|---:|---:|---:|---|
| True | cold | 180.302 | 3.739 | 41.477 | 1.376 | miss |
| True | warm | 65.554 | 3.368 | 44.649 | 1.165 | hit |
| False | cold | 183.663 | 2.111 | 42.732 | 1.452 | miss |
| False | warm | 67.987 | 1.687 | 45.830 | 1.458 | hit |

## B. Local manifest open: Airflow `ObjectStoragePath` vs `pathlib.Path`

Cosmos always wraps `manifest_path` as `ObjectStoragePath`. This probe patches `DbtGraph._load_manifest_from_file` in the child process (via `BENCH_MANIFEST_PATHLIB=1`) to read with `pathlib.Path` instead. Same DAG otherwise.

| manifest open | phase | parse s | manifest_file_read s | json_load s | task_construction s |
|---|---|---:|---:|---:|---:|
| ObjectStoragePath | cold | 61.738 | 0.712 | 0.842 | 41.157 |
| ObjectStoragePath | warm | 66.155 | 1.018 | 0.889 | 43.479 |
| pathlib.Path | cold | 64.165 | 0.081 | 0.629 | 43.278 |
| pathlib.Path | warm | 68.053 | 0.084 | 0.689 | 45.971 |
