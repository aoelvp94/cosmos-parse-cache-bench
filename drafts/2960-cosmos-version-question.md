# Draft comment for astronomer/astronomer-cosmos#2960

Do not post this from the bench agent. Paste manually if you want it on the issue.

---

## Follow-up after #3179: should the dbt ls cache key include a Cosmos version signal?

Thanks for landing [#3179](https://github.com/astronomer/astronomer-cosmos/pull/3179) — that covers the `--output-keys` / `source_rendering_behavior` side of this issue.

I checked current `main` (`8ad39ef2`, still reports `cosmos.__version__ == 1.16.0`) and `_calculate_dbt_ls_cache_current_version` / `DbtGraph.dbt_ls_cache_key_args` still do **not** include the Cosmos package version (or any other parser/schema constant). So if an upgrade leaves the hashed flags and the dbt project untouched, the Airflow Variable cache is reused.

### What we measured

Local Airflow 3.3.2 `DagBag` parse, Python 3.12.3, dbt-core 1.12.6 / dbt-duckdb 1.11.1, one machine (`cursor`, 4 vCPU). Repro (and candidate patch) live in [aoelvp94/cosmos-parse-cache-bench](https://github.com/aoelvp94/cosmos-parse-cache-bench):

```bash
just setup
just repro-2960-cosmos-version
```

| scenario | step | cosmos version | cache | dbt ls | tasks | hashed key args |
|---|---|---|---|---:|---:|---|
| A | cold / warm on main | `1.16.0` | miss → hit | 1 → 0 | 72 | `88f09ee6…` (same) |
| B | write on main, read after only `__version__` → `1.16.0+repro` | bump only | **hit** | 0 | 72 | `88f09ee6…` (unchanged) |
| C | same as B, reader patches `parse_dbt_ls_output` to drop `stg_` models | bump only | **hit** | 0 | 72 → 48 | same hash |
| D | candidate patch: write at `1.16.0`, read at `1.16.0+repro` | patched | miss | 1 | 72 | `bc525163…` → `24d836b4…` |

Full table + raw JSON: `results/repro-2960-cosmos-version.md` in that repo. Candidate patch: `patches/2960-cosmos-version-in-dbt-ls-cache-key.patch` (adds `cosmos=={__version__}` to `dbt_ls_cache_key_args`), with a unit test sketch in `patches/2960-test_dbt_ls_cache_key_args_cosmos_version.py` and a one-line `caching.rst` note in `patches/2960-caching-rst-cosmos-version.snippet.rst`.

### Honesty on "stale parse"

The Variable stores compressed `dbt ls` stdout. On a hit, Cosmos still calls `parse_dbt_ls_output`. Scenario C shows a reader-side parse change *does* apply without re-running `dbt ls` (72 → 48 tasks). So the remaining upgrade risk is mostly "new Cosmos would have needed different stdout / different command construction that is not already in the hashed args," or wanting a deliberate hard refresh — not freezing the old Python parser forever. Output-key list changes are already covered by #3179; profile/target is [#3184](https://github.com/astronomer/astronomer-cosmos/pull/3184).

### Question for maintainers

Do you want a Cosmos version signal in the dbt ls cache key?

1. **`cosmos.__version__`** — simple; every upgrade (including unrelated patches) forces one `dbt ls` per DAG once.
2. **Dedicated `DBT_LS_CACHE_SCHEMA_VERSION` (or similar) constant** — bump only when command construction / parse expectations change; no refresh on unrelated releases.
3. **Hash of `parse_dbt_ls_output` source** — same idea as `YamlSelectors.impl_version` (MD5 of class source); automatic when the parser changes, no refresh on unrelated Cosmos edits outside that function.

Happy to open a small PR for whichever option you prefer, or leave it as "wontfix / covered enough by #3179."
