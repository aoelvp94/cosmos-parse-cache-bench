"""Isolated micro-benchmark: Airflow `a >> b` dependency wiring vs DAG size.

No dbt / Cosmos required. Reproduces the superlinear cost of
`DAGNode._set_relatives` when `DAG.__hash__` includes `task_ids`.

Writes results/dependency-wiring-<tag>.md and optional before/after with the
local Airflow patch applied in-process.
"""
from __future__ import annotations

import argparse
import importlib
import json
import platform
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PY = ROOT / ".venv" / "bin" / "python"


def versions() -> dict[str, str]:
    import airflow

    try:
        import cosmos

        cos = cosmos.__version__
    except Exception:
        cos = "n/a"
    return {
        "python": sys.version.split()[0],
        "airflow": airflow.__version__,
        "cosmos": cos,
        "platform": platform.platform(),
        "machine": f"{platform.machine()} nproc-ish",
    }


def _empty_operator_cls():
    from airflow.providers.standard.operators.empty import EmptyOperator

    return EmptyOperator


def make_tasks(n: int, dag_id: str):
    from airflow.sdk import DAG

    EmptyOperator = _empty_operator_cls()
    with DAG(dag_id=dag_id, start_date=datetime(2024, 1, 1), schedule=None, catchup=False) as dag:
        tasks = [EmptyOperator(task_id=f"t_{i:05d}") for i in range(n)]
    return dag, tasks


def wire_chain(tasks) -> int:
    edges = 0
    for i in range(len(tasks) - 1):
        tasks[i] >> tasks[i + 1]
        edges += 1
    return edges


def wire_parent_child_fan(tasks, parents: int) -> int:
    """Each non-root task depends on one parent (similar density to a shallow dbt DAG)."""
    edges = 0
    for i in range(parents, len(tasks)):
        tasks[i % parents] >> tasks[i]
        edges += 1
    return edges


def dag_fingerprint(dag) -> dict:
    """Stable identity of tasks + edges for before/after checks."""
    task_ids = sorted(dag.task_ids)
    edges = sorted(
        (u, t.task_id)
        for t in dag.tasks
        for u in sorted(t.upstream_task_ids)
    )
    return {
        "n_tasks": len(task_ids),
        "n_edges": len(edges),
        "task_ids_sha": __import__("hashlib").sha256("\n".join(task_ids).encode()).hexdigest()[:16],
        "edges_sha": __import__("hashlib").sha256("\n".join(f"{a}->{b}" for a, b in edges).encode()).hexdigest()[:16],
    }


def time_hash(dag, repeats: int = 30) -> float:
    t0 = time.perf_counter()
    for _ in range(repeats):
        hash(dag)
    return (time.perf_counter() - t0) / repeats


def apply_airflow_identity_patch() -> str:
    """Replace set[DAG] hashing in DAGNode._set_relatives with object-identity checks."""
    import airflow.sdk.definitions._internal.node as node_mod

    orig = node_mod.DAGNode._set_relatives

    def _set_relatives(self, task_or_task_list, upstream: bool = False, edge_modifier=None):
        from airflow.sdk.bases.operator import BaseOperator
        from airflow.sdk.definitions.mappedoperator import MappedOperator

        if not isinstance(task_or_task_list, (list, tuple)):
            from collections.abc import Sequence as Seq

            if not isinstance(task_or_task_list, Seq) or isinstance(task_or_task_list, (str, bytes)):
                task_or_task_list = [task_or_task_list]

        task_list = []
        for task_object in task_or_task_list:
            task_object.update_relative(self, not upstream, edge_modifier=edge_modifier)
            relatives = task_object.leaves if upstream else task_object.roots
            for task in relatives:
                if not isinstance(task, (BaseOperator, MappedOperator)):
                    raise TypeError(
                        f"Relationships can only be set between Operators; received {task.__class__.__name__}"
                    )
                task_list.append(task)

        # FIX: do not put DAG instances in a set (DAG.__hash__ includes task_ids → O(N) per edge).
        dag = None
        for task in [*self.roots, *task_list]:
            if task.has_dag() and task.dag:
                if dag is None:
                    dag = task.dag
                elif task.dag is not dag:
                    raise RuntimeError(
                        f"Tried to set relationships between tasks in more than one Dag: {[dag, task.dag]}"
                    )
        if dag is None:
            raise ValueError(
                "Tried to create relationships between tasks that don't have Dags yet. "
                f"Set the Dag for at least one task and try again: {[self, *task_list]}"
            )

        if not self.has_dag():
            self.dag = dag

        for task in task_list:
            if dag and not task.has_dag():
                dag.add_task(task)
            if upstream:
                task.downstream_task_ids.add(self.node_id)
                self.upstream_task_ids.add(task.node_id)
                if edge_modifier:
                    edge_modifier.add_edge_info(dag, task.node_id, self.node_id)
            else:
                self.downstream_task_ids.add(task.node_id)
                task.upstream_task_ids.add(self.node_id)
                if edge_modifier:
                    edge_modifier.add_edge_info(dag, self.node_id, task.node_id)

    node_mod.DAGNode._set_relatives = _set_relatives  # type: ignore[method-assign]
    # TaskGroup inherits / overrides _set_relatives and calls task.set_downstream → DAGNode path.
    return f"{node_mod.__file__}::DAGNode._set_relatives (identity instead of set[DAG])"


def run_once(n: int, mode: str, patched: bool) -> dict:
    dag, tasks = make_tasks(n, dag_id=f"wire_{mode}_{n}_{int(patched)}")
    hash_s = time_hash(dag)
    t0 = time.perf_counter()
    if mode == "chain":
        edges = wire_chain(tasks)
    elif mode == "fan":
        edges = wire_parent_child_fan(tasks, parents=max(1, n // 10))
    else:
        raise ValueError(mode)
    wire_s = time.perf_counter() - t0
    fp = dag_fingerprint(dag)
    return {
        "n": n,
        "mode": mode,
        "patched": patched,
        "edges": edges,
        "wire_s": round(wire_s, 6),
        "hash_once_s": round(hash_s, 9),
        "est_hash_cost_s": round(edges * 2 * hash_s, 6),
        "fingerprint": fp,
    }


def median_rows(rows: list[dict], key: str) -> float:
    return statistics.median([r[key] for r in rows])


def write_report(rows: list[dict], path: Path, tag: str, ver: dict) -> None:
    lines = [
        f"# Dependency-wiring micro-benchmark (`{tag}`)",
        "",
        "Isolated Airflow-only benchmark (EmptyOperator, no dbt/Cosmos). "
        "One machine; medians over the listed rounds.",
        "",
        "## Versions",
        "",
        f"- Python {ver['python']}",
        f"- Airflow {ver['airflow']}",
        f"- Cosmos {ver['cosmos']} (not used by this microbench)",
        f"- platform: `{ver['platform']}`",
        "",
        "## Results",
        "",
        "| n tasks | mode | patched | wire s (median) | min | max | edges | hash_once ms | est 2·E·hash s | rounds |",
        "|---:|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    keys = sorted({(r["n"], r["mode"], r["patched"]) for r in rows})
    for n, mode, patched in keys:
        rs = [r for r in rows if r["n"] == n and r["mode"] == mode and r["patched"] == patched]
        ws = [r["wire_s"] for r in rs]
        lines.append(
            f"| {n} | {mode} | {str(patched).lower()} | {statistics.median(ws):.4f} | "
            f"{min(ws):.4f} | {max(ws):.4f} | {rs[0]['edges']} | "
            f"{statistics.median([r['hash_once_s'] for r in rs])*1000:.3f} | "
            f"{statistics.median([r['est_hash_cost_s'] for r in rs]):.4f} | {len(rs)} |"
        )

    # Fingerprint equality before/after for matching (n, mode)
    lines += ["", "## Fingerprint equality (unpatched vs patched)", ""]
    lines += [
        "| n | mode | same task_ids_sha | same edges_sha | unpatched tasks/edges | patched tasks/edges |",
        "|---:|---|---|---|---|---|",
    ]
    for n, mode in sorted({(r["n"], r["mode"]) for r in rows}):
        u = next((r for r in rows if r["n"] == n and r["mode"] == mode and not r["patched"]), None)
        p = next((r for r in rows if r["n"] == n and r["mode"] == mode and r["patched"]), None)
        if not u or not p:
            continue
        fu, fp = u["fingerprint"], p["fingerprint"]
        lines.append(
            f"| {n} | {mode} | {fu['task_ids_sha'] == fp['task_ids_sha']} | "
            f"{fu['edges_sha'] == fp['edges_sha']} | {fu['n_tasks']}/{fu['n_edges']} | "
            f"{fp['n_tasks']}/{fp['n_edges']} |"
        )

    lines += [
        "",
        "## Root cause (measured)",
        "",
        "Each `a >> b` calls `DAGNode._set_relatives`, which builds `set[DAG]` from the "
        "endpoints' `.dag`. `DAG.__hash__` (Airflow SDK) includes `task_ids`, and "
        "`task_ids` materializes `list(self.task_dict)` — **O(N) per hash**. With E edges "
        "that is **O(E·N)**. `getattr` for the list branch also reads `task_ids` twice per hash.",
        "",
        "Fix under test: resolve the single shared DAG by **object identity** (`is`) instead "
        "of hashing DAGs into a set. Same edges; no change to `upstream_task_ids` / "
        "`downstream_task_ids` semantics.",
        "",
        f"Generated at {datetime.now(timezone.utc).isoformat()}.",
        "",
    ]
    path.write_text("\n".join(lines))
    print(path.read_text())


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", default="500,1000,2500,5000,10000")
    ap.add_argument("--modes", default="chain,fan")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--tag", default=datetime.now().strftime("%Y%m%d-%H%M"))
    ap.add_argument("--compare-patch", action="store_true",
                    help="Run unpatched then in-process identity patch and compare")
    a = ap.parse_args()

    sizes = [int(x) for x in a.sizes.split(",") if x.strip()]
    modes = [x for x in a.modes.split(",") if x.strip()]
    ver = versions()
    rows: list[dict] = []
    out_dir = ROOT / "results"
    out_dir.mkdir(exist_ok=True)
    raw = out_dir / f"raw-dependency-wiring-{a.tag}.jsonl"
    if raw.exists():
        raw.unlink()

    phases = [False, True] if a.compare_patch else [False]
    for patched in phases:
        if patched:
            note = apply_airflow_identity_patch()
            print(f"[patch] {note}", flush=True)
        for n in sizes:
            for mode in modes:
                for r in range(a.rounds):
                    rec = run_once(n, mode, patched)
                    rec["round"] = r
                    rec["versions"] = ver
                    rows.append(rec)
                    with raw.open("a") as fp:
                        fp.write(json.dumps(rec) + "\n")
                    print(
                        f"  n={n} {mode} patched={patched} r{r}: "
                        f"wire={rec['wire_s']:.4f}s edges={rec['edges']} "
                        f"hash_ms={rec['hash_once_s']*1000:.3f}",
                        flush=True,
                    )

    write_report(rows, out_dir / f"dependency-wiring-{a.tag}.md", a.tag, ver)


if __name__ == "__main__":
    main()
