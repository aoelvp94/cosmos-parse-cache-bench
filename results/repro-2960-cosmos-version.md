# #2960 follow-up: Cosmos version in the dbt ls cache key

Measured 2026-12-29 (UTC) on one machine (`cursor`, 4 vCPU, ~16 GiB).
Python 3.12.3, Airflow 3.3.2, dbt-core 1.12.6, dbt-duckdb 1.11.1.
Cosmos under test: `astronomer/astronomer-cosmos@8ad39ef2fdc62edb9a0f0353ee30ae21453895be` (reports
`cosmos.__version__ == 1.16.0` on main tip). Real Airflow `DagBag` parse of
`dags/cosmos_bench_dag.py` with a 30-model synthetic project; shared
`AIRFLOW_HOME` Variable cache across the builds below.

`just repro-2960-cosmos-version`

## Source check (current main)

- Unpatched `dbt_ls_cache_key_args` contains a `cosmos==…` token: **false**
  (gap present = version **not** in key: **true**)
- After `patches/2960-cosmos-version-in-dbt-ls-cache-key.patch`: token present =
  **true**
- Unpatched key probe (truncated): `['--output', 'json', '--output-keys', 'name', 'unique_id', 'resource_type']…` (12 entries)
- Patched key probe includes: `['cosmos==1.16.0']`

## Result table

| scenario | step | cosmos version | cache | dbt ls | tasks | tasks sha | hashed key args |
|---|---|---|---|---:|---:|---|---|
| A | 1 cold (main) | `1.16.0` | **miss** | 1 | 72 | `40e33664a1ae` | `88f09ee63edd34344108412d0f05f7d3` |
| A | 2 warm, same install | `1.16.0` | **hit** | 0 | 72 | `40e33664a1ae` | `88f09ee63edd34344108412d0f05f7d3` |
| B | 1 cold write (main) | `1.16.0` | **miss** | 1 | 72 | `40e33664a1ae` | `88f09ee63edd34344108412d0f05f7d3` |
| B | 2 read after __version__ bump only | `1.16.0+repro` | **hit** | 0 | 72 | `40e33664a1ae` | `88f09ee63edd34344108412d0f05f7d3` |
| C | 1 cold write (main) | `1.16.0` | **miss** | 1 | 72 | `40e33664a1ae` | `88f09ee63edd34344108412d0f05f7d3` |
| C | 2 hit + parse drops stg_ models | `1.16.0+repro` | **hit** | 0 | 48 | `3029d8db7404` | `88f09ee63edd34344108412d0f05f7d3` |
| D | 1 cold write (patched, 1.16.0) | `1.16.0` | **miss** | 1 | 72 | `40e33664a1ae` | `bc525163f11a1f47baf6231c6c2f1c20` |
| D | 2 warm, same version | `1.16.0` | **hit** | 0 | 72 | `40e33664a1ae` | `bc525163f11a1f47baf6231c6c2f1c20` |
| D | 3 read after __version__ bump (patched) | `1.16.0+repro` | **miss** | 1 | 72 | `40e33664a1ae` | `24d836b410f26628b899aed757d5e56b` |

## Reading

- **A** — control: warm parse on the same install is a hit (0 `dbt ls`).
- **B** — gap confirmed: bumping only `cosmos.__version__` (same site-packages
  otherwise) keeps the hashed key args identical, so the second parse is a
  **hit** and does not re-run `dbt ls`.
- **C** — the cache stores raw `dbt ls` stdout; on a hit Cosmos still calls
  `parse_dbt_ls_output`. Dropping `stg_` models in the reader reduced tasks
  (72 → 48) while staying a hit. A pure remapping
  of existing JSON fields is therefore *not* frozen by the cache; the upgrade
  risk that remains is needing different stdout, or wanting a hard refresh.
- **D** — with the candidate patch, the same version still hits, and bumping
  `__version__` changes the hashed key args and forces a **miss** (one `dbt ls`).

Checks: A=True, B_gap=True same_hash=True, C=True, D=True,
unit=True.

## Tradeoff

Putting `cosmos.__version__` in the key means **every** Cosmos upgrade — including
an unrelated patch release — forces one `dbt ls` per DAG the first time it is
parsed after the upgrade. Alternatives discussed in
`drafts/2960-cosmos-version-question.md`:

1. A manually bumped `DBT_LS_CACHE_SCHEMA_VERSION` constant (only when parser /
   command expectations change).
2. Hash of `parse_dbt_ls_output` source (same idea as `YamlSelectors.impl_version`).

## Unit-style assertion (patched install)

```
['--output', 'json', '--output-keys', 'name', 'unique_id', 'resource_type', 'depends_on', 'original_file_path', 'tags', 'config', 'freshness', 'fqn', 'cosmos==1.16.0']
vs
['--output', 'json', '--output-keys', 'name', 'unique_id', 'resource_type', 'depends_on', 'original_file_path', 'tags', 'config', 'freshness', 'fqn', 'cosmos==1.16.1']
```

Raw rows:

```json
[
  {
    "scenario": "A",
    "step": "1 cold (main)",
    "cosmos_version": "1.16.0",
    "cache": "miss",
    "dbt_ls_calls": 1,
    "tasks": 72,
    "tasks_sha": "40e33664a1ae",
    "cache_args_hash": "88f09ee63edd34344108412d0f05f7d3",
    "cache_key_args": [
      "--output",
      "json",
      "--output-keys",
      "name",
      "unique_id",
      "resource_type",
      "depends_on",
      "original_file_path",
      "tags",
      "config",
      "freshness",
      "fqn"
    ],
    "cache_version": "cb25dcf96b8899184c3937744b61852e,88f09ee63edd34344108412d0f05f7d3"
  },
  {
    "scenario": "A",
    "step": "2 warm, same install",
    "cosmos_version": "1.16.0",
    "cache": "hit",
    "dbt_ls_calls": 0,
    "tasks": 72,
    "tasks_sha": "40e33664a1ae",
    "cache_args_hash": "88f09ee63edd34344108412d0f05f7d3",
    "cache_key_args": [
      "--output",
      "json",
      "--output-keys",
      "name",
      "unique_id",
      "resource_type",
      "depends_on",
      "original_file_path",
      "tags",
      "config",
      "freshness",
      "fqn"
    ],
    "cache_version": "cb25dcf96b8899184c3937744b61852e,88f09ee63edd34344108412d0f05f7d3"
  },
  {
    "scenario": "B",
    "step": "1 cold write (main)",
    "cosmos_version": "1.16.0",
    "cache": "miss",
    "dbt_ls_calls": 1,
    "tasks": 72,
    "tasks_sha": "40e33664a1ae",
    "cache_args_hash": "88f09ee63edd34344108412d0f05f7d3",
    "cache_key_args": [
      "--output",
      "json",
      "--output-keys",
      "name",
      "unique_id",
      "resource_type",
      "depends_on",
      "original_file_path",
      "tags",
      "config",
      "freshness",
      "fqn"
    ],
    "cache_version": "cb25dcf96b8899184c3937744b61852e,88f09ee63edd34344108412d0f05f7d3"
  },
  {
    "scenario": "B",
    "step": "2 read after __version__ bump only",
    "cosmos_version": "1.16.0+repro",
    "cache": "hit",
    "dbt_ls_calls": 0,
    "tasks": 72,
    "tasks_sha": "40e33664a1ae",
    "cache_args_hash": "88f09ee63edd34344108412d0f05f7d3",
    "cache_key_args": [
      "--output",
      "json",
      "--output-keys",
      "name",
      "unique_id",
      "resource_type",
      "depends_on",
      "original_file_path",
      "tags",
      "config",
      "freshness",
      "fqn"
    ],
    "cache_version": "cb25dcf96b8899184c3937744b61852e,88f09ee63edd34344108412d0f05f7d3"
  },
  {
    "scenario": "C",
    "step": "1 cold write (main)",
    "cosmos_version": "1.16.0",
    "cache": "miss",
    "dbt_ls_calls": 1,
    "tasks": 72,
    "tasks_sha": "40e33664a1ae",
    "cache_args_hash": "88f09ee63edd34344108412d0f05f7d3",
    "cache_key_args": [
      "--output",
      "json",
      "--output-keys",
      "name",
      "unique_id",
      "resource_type",
      "depends_on",
      "original_file_path",
      "tags",
      "config",
      "freshness",
      "fqn"
    ],
    "cache_version": "cb25dcf96b8899184c3937744b61852e,88f09ee63edd34344108412d0f05f7d3"
  },
  {
    "scenario": "C",
    "step": "2 hit + parse drops stg_ models",
    "cosmos_version": "1.16.0+repro",
    "cache": "hit",
    "dbt_ls_calls": 0,
    "tasks": 48,
    "tasks_sha": "3029d8db7404",
    "cache_args_hash": "88f09ee63edd34344108412d0f05f7d3",
    "cache_key_args": [
      "--output",
      "json",
      "--output-keys",
      "name",
      "unique_id",
      "resource_type",
      "depends_on",
      "original_file_path",
      "tags",
      "config",
      "freshness",
      "fqn"
    ],
    "cache_version": "cb25dcf96b8899184c3937744b61852e,88f09ee63edd34344108412d0f05f7d3"
  },
  {
    "scenario": "D",
    "step": "1 cold write (patched, 1.16.0)",
    "cosmos_version": "1.16.0",
    "cache": "miss",
    "dbt_ls_calls": 1,
    "tasks": 72,
    "tasks_sha": "40e33664a1ae",
    "cache_args_hash": "bc525163f11a1f47baf6231c6c2f1c20",
    "cache_key_args": [
      "--output",
      "json",
      "--output-keys",
      "name",
      "unique_id",
      "resource_type",
      "depends_on",
      "original_file_path",
      "tags",
      "config",
      "freshness",
      "fqn",
      "cosmos==1.16.0"
    ],
    "cache_version": "cb25dcf96b8899184c3937744b61852e,bc525163f11a1f47baf6231c6c2f1c20"
  },
  {
    "scenario": "D",
    "step": "2 warm, same version",
    "cosmos_version": "1.16.0",
    "cache": "hit",
    "dbt_ls_calls": 0,
    "tasks": 72,
    "tasks_sha": "40e33664a1ae",
    "cache_args_hash": "bc525163f11a1f47baf6231c6c2f1c20",
    "cache_key_args": [
      "--output",
      "json",
      "--output-keys",
      "name",
      "unique_id",
      "resource_type",
      "depends_on",
      "original_file_path",
      "tags",
      "config",
      "freshness",
      "fqn",
      "cosmos==1.16.0"
    ],
    "cache_version": "cb25dcf96b8899184c3937744b61852e,bc525163f11a1f47baf6231c6c2f1c20"
  },
  {
    "scenario": "D",
    "step": "3 read after __version__ bump (patched)",
    "cosmos_version": "1.16.0+repro",
    "cache": "miss",
    "dbt_ls_calls": 1,
    "tasks": 72,
    "tasks_sha": "40e33664a1ae",
    "cache_args_hash": "24d836b410f26628b899aed757d5e56b",
    "cache_key_args": [
      "--output",
      "json",
      "--output-keys",
      "name",
      "unique_id",
      "resource_type",
      "depends_on",
      "original_file_path",
      "tags",
      "config",
      "freshness",
      "fqn",
      "cosmos==1.16.0+repro"
    ],
    "cache_version": "cb25dcf96b8899184c3937744b61852e,24d836b410f26628b899aed757d5e56b"
  }
]
```
