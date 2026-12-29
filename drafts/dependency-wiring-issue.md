# Draft upstream issue: DAG dependency wiring is O(E·N) because `DAG.__hash__` includes `task_ids`

**Status:** local draft only. Do **not** post to `apache/airflow` or `astronomer/astronomer-cosmos` from this automation.

**Primary project:** Apache Airflow (Task SDK)  
**Secondary impact:** Astronomer Cosmos (and any large DAG that calls `a >> b` many times at parse time)

Companion measurements: [aoelvp94/cosmos-parse-cache-bench](https://github.com/aoelvp94/cosmos-parse-cache-bench) (`scripts/bench_dependency_wiring.py`, `patches/airflow-sdk-set-relatives-identity-dag.patch`).

---

## Draft issue text (for apache/airflow)

### Title

`DAGNode._set_relatives` hashes the full `task_ids` list on every `>>`, making large-DAG wiring O(E·N)

### Body

#### Description

On Airflow 3.3.2 (Task SDK), each `a >> b` / `set_downstream` goes through
`airflow.sdk.definitions._internal.node.DAGNode._set_relatives`, which builds:

```python
dags: set[DAG] = {task.dag for task in [*self.roots, *task_list] if task.has_dag() and task.dag}
```

Putting `DAG` instances in a `set` calls `DAG.__hash__`. That hash includes
`task_ids` (`_DAG_HASH_ATTRS` in `airflow/sdk/definitions/dag.py`), and
`task_ids` is implemented as `list(self.task_dict)` — **O(N) in the number of
tasks already on the DAG**. The list branch also reads the attribute twice
(`getattr` for the `isinstance` check and again for the value).

So every edge pays O(N) hashing work. Wiring E edges is **O(E·N)**. For a
chain of N tasks (E = N−1) that is quadratic in N.

This shows up loudly for Cosmos (and similar generators) that attach thousands
of edges while building a `DbtDag`: after a warm `dbt ls` cache hit, most of
the remaining parse time can be dependency wiring rather than JSON/dbt work.

#### Repro (no dbt)

```python
import time
from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator

def wire(n: int) -> float:
    with DAG(f"d{n}", start_date=datetime(2024, 1, 1), schedule=None) as dag:
        tasks = [EmptyOperator(task_id=f"t_{i}") for i in range(n)]
    t0 = time.perf_counter()
    for i in range(n - 1):
        tasks[i] >> tasks[i + 1]
    return time.perf_counter() - t0

for n in (1000, 2500, 5000, 10000):
    print(n, wire(n))
```

#### Numbers (one machine; medians of 3 rounds)

Environment: Python 3.12.3, Airflow **3.3.2**, Linux x86_64, 4 vCPU. EmptyOperator
chain only (no Cosmos/dbt). Full table in the linked bench repo
(`results/dependency-wiring-wire-micro.md`).

| n tasks | wire s (unpatched) | wire s (identity fix) | speedup |
|---:|---:|---:|---:|
| 500 | 0.023 | 0.003 | ~8× |
| 1000 | 0.079 | 0.006 | ~12× |
| 2500 | 0.401 | 0.016 | ~25× |
| 5000 | 1.618 | 0.027 | ~60× |
| 10000 | 6.953 | 0.066 | ~106× |

`hash(dag)` alone scales ~linearly with N (~0.02 ms at 500 tasks → ~0.35 ms at
10000). Estimated `2·E·hash(dag)` matches the unpatched wire time within noise,
which pins the cost on the `set[DAG]` hashing path.

Rendered task ids and edge sets were **identical** before/after the fix
(fingerprint check in the same results file).

On a Cosmos warm `dbt_ls_cache` parse of a synthetic project on the same
machine (`--no-cprofile`, n=3, tag `wire-full`):

| models | Airflow tasks | edges | dependency_wiring s before | after | warm parse s before | after |
|---:|---:|---:|---:|---:|---:|---:|
| 1000 | 2000 | 3130 | 0.379 | 0.058 | 3.872 | 3.595 |
| 5000 | 10000 | 15628 | 11.638 | 0.282 | 33.656 | 20.277 |

Task and edge SHAs matched before/after. Details:
`results/dependency-wiring-fullparse-wire-full.md`.

#### Proposed fix

In `DAGNode._set_relatives`, resolve the shared DAG by **object identity**
instead of hashing into a `set`:

```python
dag = None
for task in [*self.roots, *task_list]:
    if task.has_dag() and task.dag:
        if dag is None:
            dag = task.dag
        elif task.dag is not dag:
            raise RuntimeError(...)
if dag is None:
    raise ValueError(...)
```

Semantics stay the same: tasks still must share one DAG instance; relatives
still update `upstream_task_ids` / `downstream_task_ids` the same way.

Optional follow-ups (separate from the hot path):

- Drop `task_ids` from `_DAG_HASH_ATTRS` / `__eq__` if nothing relies on
  content-deep DAG hashing for set membership (or hash `dag_id` + `id(self)`).
- Avoid double `getattr` when coercing list attrs in `__hash__`.

#### Why not fix this only in Cosmos?

Cosmos simply calls `parent >> child` (or TaskGroup equivalents) once per dbt
edge. The quadratic work is inside Airflow’s `>>` implementation. Any large
generated DAG hits the same path. A Cosmos-only workaround (writing task-id
sets by hand) would duplicate TaskGroup leaf/root expansion and drift from
Airflow behaviour.

---

## Notes for maintainers of this draft

- Do not open the Airflow issue from CI/agents unless Aldo asks.
- Patch file in this repo: `patches/airflow-sdk-set-relatives-identity-dag.patch`.
- Microbench: `just` / `.venv/bin/python scripts/bench_dependency_wiring.py --compare-patch`.
