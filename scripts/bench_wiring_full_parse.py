"""Before/after full DagBag warm parse with the Airflow wiring patch."""
from __future__ import annotations

import argparse
import json
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from bench import VARIANTS, base_env, prepare_project, wipe_caches  # noqa: E402
from profile_parse import profile_once, versions  # noqa: E402

NODE = ROOT / ".venv/lib/python3.12/site-packages/airflow/sdk/definitions/_internal/node.py"
BAK = Path(str(NODE) + ".bak-unpatched")
PATCHED_COPY = Path(str(NODE) + ".patched-identity")


def is_patched() -> bool:
    return "task.dag is not dag" in NODE.read_text()


def ensure_bak_and_patched_copy() -> None:
    """Keep both file versions on disk so we can flip without re-diffing."""
    if not BAK.exists():
        if is_patched():
            raise SystemExit(f"missing {BAK}; restore unpatched Airflow node.py first")
        BAK.write_text(NODE.read_text())
    if not PATCHED_COPY.exists():
        if not is_patched():
            raise SystemExit(f"missing {PATCHED_COPY}; apply identity patch once first")
        PATCHED_COPY.write_text(NODE.read_text())
    # If currently patched but bak missing content check already done
    if is_patched() and not PATCHED_COPY.exists():
        PATCHED_COPY.write_text(NODE.read_text())


def set_patched(want: bool) -> None:
    ensure_bak_and_patched_copy()
    src = PATCHED_COPY if want else BAK
    NODE.write_text(src.read_text())
    # Drop cached bytecode so the next process import picks up the change.
    for pyc in NODE.parent.glob("__pycache__/node*.pyc"):
        pyc.unlink(missing_ok=True)
    assert is_patched() is want, f"expected patched={want}, got {is_patched()}"
    print(f"[patch] patched={want}", flush=True)


def run_sizes(sizes: list[int], rounds: int, import_timeout: float, label: str) -> list[dict]:
    profile_dir = ROOT / "results" / "profiles" / f"wiring-full-{label}"
    profile_dir.mkdir(parents=True, exist_ok=True)
    ver = versions()
    rows = []
    patched = is_patched()
    for n in sizes:
        proj, shape, dbt_parse_s = prepare_project(n)
        v = VARIANTS["dbt_ls_cache"]
        dag_id = f"wirefull_{label}_{n}"
        env = base_env(proj, dag_id, v["mode"])
        env.update(v["env"])
        env["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] = str(import_timeout)
        for r in range(rounds):
            wipe_caches(dag_id)
            cold = profile_once(env, f"{label}-n{n}-r{r}-cold", profile_dir, cprofile=False)
            warm = profile_once(env, f"{label}-n{n}-r{r}-warm", profile_dir, cprofile=False)
            for phase, res in (("cold", cold), ("warm", warm)):
                rec = {
                    "n": n,
                    "variant": "dbt_ls_cache",
                    "phase": phase,
                    "round": r,
                    "patched": patched,
                    "label": label,
                    "dbt_parse_s": round(dbt_parse_s, 3),
                    "versions": ver,
                    **shape,
                    "parse_s": res["parse_s"],
                    "tasks": res["tasks"],
                    "tasks_sha": res["tasks_sha"],
                    "edges": res.get("edges"),
                    "edges_sha": res.get("edges_sha"),
                    "cache": res["cache"],
                    "dependency_wiring_s": res.get("rollups", {}).get("dependency_wiring_s"),
                    "task_construction_s": res.get("rollups", {}).get("task_construction_s"),
                    "json_load_s": res.get("rollups", {}).get("json_load_s"),
                    "build_airflow_graph_s": res.get("rollups", {}).get("build_airflow_graph_s"),
                    "rss_peak_mb": res["rss_peak_mb"],
                }
                rows.append(rec)
                print(
                    f"  [{label}] patched={patched} n={n} r{r} {phase}: parse={res['parse_s']:.3f}s "
                    f"wire={rec['dependency_wiring_s']} tasks={res['tasks']} edges={res.get('edges')} "
                    f"cache={res['cache']} sha={res['tasks_sha']}/{res.get('edges_sha')}",
                    flush=True,
                )
    return rows


def write_report(before: list[dict], after: list[dict], tag: str) -> Path:
    out = ROOT / "results" / f"dependency-wiring-fullparse-{tag}.md"
    warm_b = [r for r in before if r["phase"] == "warm"]
    warm_a = [r for r in after if r["phase"] == "warm"]
    ver = (warm_b or warm_a)[0]["versions"]
    lines = [
        f"# Full DagBag before/after Airflow wiring patch (`{tag}`)",
        "",
        "Warm `dbt_ls_cache` only, `--no-cprofile`, synthetic dbt-duckdb, one machine. "
        "Patch: `patches/airflow-sdk-set-relatives-identity-dag.patch`.",
        "",
        f"- Python {ver['python']}, Airflow {ver['airflow']}, Cosmos {ver['cosmos']}",
        f"- platform: `{ver['platform']}`",
        "",
        "## Warm parse medians",
        "",
        "| models | patched | parse s | dependency_wiring s | task_construction s | tasks | edges | cache | rounds |",
        "|---:|---|---:|---:|---:|---:|---:|---|---:|",
    ]
    for n in sorted({r["n"] for r in warm_b + warm_a}):
        for patched, group in ((False, warm_b), (True, warm_a)):
            rs = [r for r in group if r["n"] == n]
            if not rs:
                continue
            lines.append(
                f"| {n} | {str(patched).lower()} | {statistics.median([r['parse_s'] for r in rs]):.3f} | "
                f"{statistics.median([float(r['dependency_wiring_s']) for r in rs]):.3f} | "
                f"{statistics.median([float(r['task_construction_s']) for r in rs]):.3f} | "
                f"{rs[0]['tasks']} | {rs[0]['edges']} | {rs[0]['cache']} | {len(rs)} |"
            )

    lines += [
        "",
        "## DAG identity (warm, first round fingerprints)",
        "",
        "| models | same tasks_sha | same edges_sha | before sha | after sha |",
        "|---:|---|---|---|---|",
    ]
    for n in sorted({r["n"] for r in warm_b}):
        b = next(r for r in warm_b if r["n"] == n)
        a = next(r for r in warm_a if r["n"] == n)
        lines.append(
            f"| {n} | {b['tasks_sha'] == a['tasks_sha']} | {b['edges_sha'] == a['edges_sha']} | "
            f"{b['tasks_sha']}/{b['edges_sha']} | {a['tasks_sha']}/{a['edges_sha']} |"
        )

    lines += ["", f"Generated at {datetime.now(timezone.utc).isoformat()}.", ""]
    out.write_text("\n".join(lines) + "\n")
    print(out.read_text())
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", default="1000,5000")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--tag", default=datetime.now().strftime("%Y%m%d-%H%M"))
    ap.add_argument("--import-timeout", type=float, default=600)
    a = ap.parse_args()
    sizes = [int(x) for x in a.sizes.split(",") if x.strip()]

    # Capture patched copy if we already applied it, then start from unpatched.
    if is_patched():
        PATCHED_COPY.write_text(NODE.read_text())
        if not BAK.exists():
            raise SystemExit("patched but no bak-unpatched; cannot baseline")
    ensure_bak_and_patched_copy()

    set_patched(False)
    before = run_sizes(sizes, a.rounds, a.import_timeout, "before")
    set_patched(True)
    after = run_sizes(sizes, a.rounds, a.import_timeout, "after")

    raw = ROOT / "results" / f"raw-dependency-wiring-fullparse-{a.tag}.jsonl"
    with raw.open("w") as fp:
        for r in before + after:
            fp.write(json.dumps(r) + "\n")
    write_report(before, after, a.tag)
    print(f"[done] left patched=True; restore: cp {BAK} {NODE}", flush=True)


if __name__ == "__main__":
    main()
