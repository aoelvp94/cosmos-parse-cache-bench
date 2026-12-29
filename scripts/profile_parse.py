"""Orchestrate phase + cProfile runs for dbt_ls_cache warm and dbt_manifest.

Writes:
  results/raw-profile-<tag>.jsonl
  results/profile-<tag>.md
  results/profiles/<label>-cprofile.txt / .pstats
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from bench import VARIANTS, base_env, prepare_project, wipe_caches  # noqa: E402

PY = ROOT / ".venv" / "bin" / "python"
PROFILE_VARIANTS = ("dbt_ls_cache", "dbt_manifest")


def versions() -> dict[str, str]:
    code = (
        "import sys, airflow, cosmos, importlib.util\n"
        "orjson = importlib.util.find_spec('orjson')\n"
        "print(sys.version.split()[0])\n"
        "print(airflow.__version__)\n"
        "print(cosmos.__version__)\n"
        "print('yes' if orjson else 'no')\n"
    )
    p = subprocess.run([str(PY), "-c", code], capture_output=True, text=True, check=True)
    py_v, af_v, cos_v, orjson = p.stdout.strip().splitlines()
    dbt = subprocess.run(
        [str(ROOT / ".venv-dbt" / "bin" / "dbt"), "--version"],
        capture_output=True, text=True,
    )
    dbt_core = next((ln.split(":", 1)[1].strip() for ln in dbt.stdout.splitlines() if "installed:" in ln), "?")
    return {
        "python": py_v,
        "airflow": af_v,
        "cosmos": cos_v,
        "dbt_core": dbt_core,
        "orjson_installed": orjson,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor() or platform.machine(),
    }


def profile_once(env: dict[str, str], label: str, profile_dir: Path, *, cprofile: bool = True) -> dict:
    env = dict(env)
    env["BENCH_PROFILE_DIR"] = str(profile_dir)
    env["BENCH_PROFILE_LABEL"] = label
    env["BENCH_PHASES"] = "1"
    env["BENCH_CPROFILE"] = "1" if cprofile else "0"
    t0 = time.perf_counter()
    p = subprocess.run(
        [str(PY), str(ROOT / "scripts" / "profile_once.py"), str(ROOT / "dags" / "cosmos_bench_dag.py")],
        env=env, capture_output=True, text=True, timeout=1800,
    )
    wall = time.perf_counter() - t0
    line = next((ln for ln in p.stdout.splitlines() if ln.startswith("BENCH_RESULT ")), None)
    if not line:
        raise RuntimeError(f"profile failed rc={p.returncode}\n{p.stderr[-4000:]}\n{p.stdout[-2000:]}")
    res = json.loads(line[len("BENCH_RESULT "):])
    res["process_wall_s"] = round(wall, 3)
    if res["import_errors"]:
        raise RuntimeError(f"import errors: {res['import_errors']}")
    res["status"] = "ok"
    return res


def run_matrix(
    sizes: list[int],
    rounds: int,
    tag: str,
    import_timeout: float,
    with_orjson: bool,
    *,
    cprofile: bool = True,
) -> list[dict]:
    out_dir = ROOT / "results"
    out_dir.mkdir(exist_ok=True)
    profile_dir = out_dir / "profiles" / tag
    profile_dir.mkdir(parents=True, exist_ok=True)
    raw = out_dir / f"raw-profile-{tag}.jsonl"
    if raw.exists():
        raw.unlink()

    ver = versions()
    rows: list[dict] = []
    orjson_modes = [False, True] if with_orjson else [False]

    for n in sizes:
        proj, shape, dbt_parse_s = prepare_project(n)
        print(f"[n={n}] shape={shape} dbt_parse_s={dbt_parse_s:.2f}", flush=True)
        for vname in PROFILE_VARIANTS:
            v = VARIANTS[vname]
            for use_orjson in orjson_modes:
                if use_orjson and vname != "dbt_manifest":
                    # orjson is only wired into Cosmos' manifest loader
                    continue
                suffix = "-orjson" if use_orjson else ""
                dag_id = f"prof_{vname}_{n}{suffix.replace('-', '_')}"
                env = base_env(proj, dag_id, v["mode"])
                env.update(v["env"])
                env["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] = str(import_timeout)
                if use_orjson:
                    env["AIRFLOW__COSMOS__ENABLE_ORJSON_PARSER"] = "True"
                for r in range(rounds):
                    wipe_caches(dag_id)
                    # Always cold then warm; we profile the warm parse (cache hit / stable manifest).
                    cold = profile_once(env, f"n{n}-{vname}{suffix}-r{r}-cold", profile_dir, cprofile=cprofile)
                    warm = profile_once(env, f"n{n}-{vname}{suffix}-r{r}-warm", profile_dir, cprofile=cprofile)
                    for phase, res in (("cold", cold), ("warm", warm)):
                        rec = {
                            "n": n,
                            "variant": vname,
                            "orjson": use_orjson,
                            "round": r,
                            "phase": phase,
                            "dbt_parse_s": round(dbt_parse_s, 3),
                            "versions": ver,
                            **shape,
                            **res,
                        }
                        rows.append(rec)
                        with raw.open("a") as fp:
                            fp.write(json.dumps(rec) + "\n")
                        roll = res.get("rollups", {})
                        print(
                            f"  {vname}{suffix:7s} r{r} {phase}: parse={res['parse_s']:.2f}s "
                            f"json={roll.get('json_load_s', 0):.3f} "
                            f"nodes={roll.get('dbt_node_parse_s', 0):.3f} "
                            f"tasks={roll.get('task_construction_s', 0):.3f} "
                            f"wire={roll.get('dependency_wiring_s', 0):.3f} "
                            f"hash={roll.get('project_folder_hash_s', 0):.3f} "
                            f"cache={res['cache']} rss={res['rss_peak_mb']}MB",
                            flush=True,
                        )
    return rows


def _median(vals: list[float]) -> float:
    s = sorted(vals)
    mid = len(s) // 2
    if not s:
        return float("nan")
    if len(s) % 2:
        return s[mid]
    return (s[mid - 1] + s[mid]) / 2


def write_summary(rows: list[dict], path: Path, tag: str) -> None:
    # Prefer warm rows for the phase table (cache hit / no dbt ls).
    warm = [r for r in rows if r["phase"] == "warm"]
    ver = warm[0]["versions"] if warm else {}
    lines = [
        f"# Parse-phase profile (`{tag}`)",
        "",
        "One machine, synthetic dbt-duckdb projects. Numbers are **medians** over the listed rounds.",
        "Do not treat them as a multi-machine or CI baseline.",
        "",
        "When cProfile is enabled, absolute wall times are inflated (especially "
        "`task_construction` / `dependency_wiring`); use `--no-cprofile` for absolute phase "
        "seconds and keep a cProfile run for the top-function dumps.",
        "",
        "## Versions",
        "",
        f"- Python {ver.get('python')}",
        f"- Airflow {ver.get('airflow')}",
        f"- Cosmos {ver.get('cosmos')}",
        f"- dbt-core {ver.get('dbt_core')}",
        f"- orjson installed: {ver.get('orjson_installed')}",
        f"- platform: `{ver.get('platform')}`",
        "",
        "## Phase breakdown (warm parse)",
        "",
        "| models | variant | orjson | parse s | json_load s | manifest_file_read s | dbt_node_parse s | selection s | update_node_dependency s | task_construction s | dependency_wiring s | project_folder_hash s | cache_version_calc s | build_airflow_graph s | converter (parse+build) s | dagbag−converter s | tasks | cache | rounds |",
        "|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|",
    ]
    keys = sorted(
        {(r["n"], r["variant"], bool(r.get("orjson"))) for r in warm},
        key=lambda k: (k[0], PROFILE_VARIANTS.index(k[1]) if k[1] in PROFILE_VARIANTS else 99, k[2]),
    )
    for n, v, oj in keys:
        rs = [r for r in warm if r["n"] == n and r["variant"] == v and bool(r.get("orjson")) == oj]
        def col(key: str) -> float:
            vals = [r.get("rollups", {}).get(key) for r in rs]
            nums = [float(x) for x in vals if x is not None]
            return _median(nums) if nums else float("nan")

        def fmt(x: float) -> str:
            return "" if x != x else f"{x:.3f}"  # NaN -> blank

        lines.append(
            f"| {n} | {v} | {str(oj).lower()} | {_median([r['parse_s'] for r in rs]):.3f} | "
            f"{fmt(col('json_load_s'))} | {fmt(col('manifest_file_read_s'))} | {fmt(col('dbt_node_parse_s'))} | "
            f"{fmt(col('selection_s'))} | {fmt(col('update_node_dependency_s'))} | "
            f"{fmt(col('task_construction_s'))} | {fmt(col('dependency_wiring_s'))} | "
            f"{fmt(col('project_folder_hash_s'))} | {fmt(col('cache_version_calc_s'))} | "
            f"{fmt(col('build_airflow_graph_s'))} | {fmt(col('converter_init_s'))} | "
            f"{fmt(col('dagbag_minus_converter_s'))} | {max(r['tasks'] for r in rs)} | "
            f"{'/'.join(sorted({r['cache'] for r in rs}))} | {len(rs)} |"
        )

    lines += [
        "",
        "## Isolated JSON parse (same inputs, outside DagBag)",
        "",
        "| models | variant | orjson setting | manifest bytes | manifest std json s | manifest orjson s | ls lines | ls std json s | ls orjson s | rounds |",
        "|---:|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for n, v, oj in keys:
        rs = [r for r in warm if r["n"] == n and r["variant"] == v and bool(r.get("orjson")) == oj]
        iso = [r.get("isolated_json") or {} for r in rs]

        def med_key(k: str) -> str:
            vals = [float(i[k]) for i in iso if k in i]
            return f"{_median(vals):.4f}" if vals else ""

        mb = next((i.get("manifest_bytes") for i in iso if "manifest_bytes" in i), "")
        ll = next((i.get("ls_lines") for i in iso if "ls_lines" in i), "")
        lines.append(
            f"| {n} | {v} | {str(oj).lower()} | {mb} | {med_key('manifest_std_json_s')} | "
            f"{med_key('manifest_orjson_s')} | {ll} | {med_key('ls_lines_std_json_s')} | "
            f"{med_key('ls_lines_orjson_s')} | {len(rs)} |"
        )

    lines += [
        "",
        "## Share of warm parse time (median)",
        "",
        "JSON share uses the instrumented `json_load` phase inside Cosmos (true `json.loads` / "
        "`orjson.loads` only — not file I/O). For `DBT_MANIFEST`, `manifest_file_read` is separate "
        "(Airflow `ObjectStoragePath.open`). Rendering share is everything else in `parse_s`.",
        "",
        "| models | variant | orjson | parse s | json_load s | json % of parse | non-JSON s | non-JSON % |",
        "|---:|---|---|---:|---:|---:|---:|---:|",
    ]
    for n, v, oj in keys:
        rs = [r for r in warm if r["n"] == n and r["variant"] == v and bool(r.get("orjson")) == oj]
        ps = _median([r["parse_s"] for r in rs])
        js = _median([float(r.get("rollups", {}).get("json_load_s", 0.0) or 0.0) for r in rs])
        pct = (100.0 * js / ps) if ps else 0.0
        lines.append(
            f"| {n} | {v} | {str(oj).lower()} | {ps:.3f} | {js:.3f} | {pct:.1f}% | {ps - js:.3f} | {100 - pct:.1f}% |"
        )

    lines += [
        "",
        "## Artifacts",
        "",
        f"- Raw JSONL: `results/raw-profile-{tag}.jsonl`",
        f"- cProfile dumps: `results/profiles/{tag}/`",
        "",
        f"Generated at {datetime.now(timezone.utc).isoformat()}.",
        "",
    ]
    path.write_text("\n".join(lines))
    print(path.read_text())


def maybe_hotspot_experiment(sizes: list[int], tag: str, import_timeout: float) -> Path | None:
    """Cheap before/after experiments at max size (local only, not claimed as upstream fixes)."""
    if not sizes:
        return None
    n = max(sizes)
    out = ROOT / "results" / f"profile-hotspot-{tag}.md"
    proj, shape, dbt_parse_s = prepare_project(n)
    profile_dir = ROOT / "results" / "profiles" / f"{tag}-hotspot"
    profile_dir.mkdir(parents=True, exist_ok=True)
    lines = [
        f"# Hotspot experiments at n={n} (`{tag}`)",
        "",
        "Local only. Measured on this machine with the same synthetic project. "
        "These are not proposed upstream patches — just before/after probes.",
        "",
        f"dbt_parse_s (manifest build, out of band): {dbt_parse_s:.2f}; shape={shape}",
        "",
    ]

    # --- A: enable_dag_versioning on vs off (dbt_ls_cache warm) ---
    lines += [
        "## A. `[cosmos] enable_dag_versioning` on vs off (`dbt_ls_cache`)",
        "",
        "Folder hashing still runs for the dbt ls cache version check; this flag only skips "
        "appending the project hash to `dag.doc_md`.",
        "",
        "| enable_dag_versioning | phase | parse s | project_folder_hash s | task_construction s | json_load s | cache |",
        "|---|---|---:|---:|---:|---:|---|",
    ]
    for enabled in (True, False):
        v = VARIANTS["dbt_ls_cache"]
        dag_id = f"prof_hotspot_dv_{n}_{int(enabled)}"
        env = base_env(proj, dag_id, v["mode"])
        env.update(v["env"])
        env["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] = str(import_timeout)
        env["AIRFLOW__COSMOS__ENABLE_DAG_VERSIONING"] = "True" if enabled else "False"
        wipe_caches(dag_id)
        cold = profile_once(env, f"hotspot-dv{int(enabled)}-cold", profile_dir)
        warm = profile_once(env, f"hotspot-dv{int(enabled)}-warm", profile_dir)
        for phase, res in (("cold", cold), ("warm", warm)):
            roll = res.get("rollups", {})
            lines.append(
                f"| {enabled} | {phase} | {res['parse_s']:.3f} | "
                f"{roll.get('project_folder_hash_s', 0):.3f} | {roll.get('task_construction_s', 0):.3f} | "
                f"{roll.get('json_load_s', 0):.3f} | {res['cache']} |"
            )
            print(
                f"  hotspot dag_versioning={enabled} {phase} parse={res['parse_s']:.3f}s "
                f"hash={roll.get('project_folder_hash_s')} tasks={roll.get('task_construction_s')}",
                flush=True,
            )

    # --- B: ObjectStoragePath vs pathlib for local manifest open (dbt_manifest) ---
    lines += [
        "",
        "## B. Local manifest open: Airflow `ObjectStoragePath` vs `pathlib.Path`",
        "",
        "Cosmos always wraps `manifest_path` as `ObjectStoragePath`. This probe patches "
        "`DbtGraph._load_manifest_from_file` in the child process (via `BENCH_MANIFEST_PATHLIB=1`) "
        "to read with `pathlib.Path` instead. Same DAG otherwise.",
        "",
        "| manifest open | phase | parse s | manifest_file_read s | json_load s | task_construction s |",
        "|---|---|---:|---:|---:|---:|",
    ]
    for use_pathlib in (False, True):
        v = VARIANTS["dbt_manifest"]
        dag_id = f"prof_hotspot_osp_{n}_{int(use_pathlib)}"
        env = base_env(proj, dag_id, v["mode"])
        env.update(v["env"])
        env["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] = str(import_timeout)
        if use_pathlib:
            env["BENCH_MANIFEST_PATHLIB"] = "1"
        wipe_caches(dag_id)
        # manifest has no cold/warm cache difference that matters; still do one warm after cold
        cold = profile_once(env, f"hotspot-osp{int(use_pathlib)}-cold", profile_dir)
        warm = profile_once(env, f"hotspot-osp{int(use_pathlib)}-warm", profile_dir)
        label = "pathlib.Path" if use_pathlib else "ObjectStoragePath"
        for phase, res in (("cold", cold), ("warm", warm)):
            roll = res.get("rollups", {})
            lines.append(
                f"| {label} | {phase} | {res['parse_s']:.3f} | "
                f"{roll.get('manifest_file_read_s', 0):.3f} | {roll.get('json_load_s', 0):.3f} | "
                f"{roll.get('task_construction_s', 0):.3f} |"
            )
            print(
                f"  hotspot manifest_open={label} {phase} parse={res['parse_s']:.3f}s "
                f"read={roll.get('manifest_file_read_s')} json={roll.get('json_load_s')}",
                flush=True,
            )

    out.write_text("\n".join(lines) + "\n")
    print(out.read_text())
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", default="1000,5000")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--tag", default=datetime.now().strftime("%Y%m%d-%H%M"))
    ap.add_argument("--import-timeout", type=float, default=600)
    ap.add_argument("--with-orjson", action="store_true",
                    help="Also profile DBT_MANIFEST with AIRFLOW__COSMOS__ENABLE_ORJSON_PARSER=True (needs orjson)")
    ap.add_argument("--hotspot-experiment", action="store_true",
                    help="Also run enable_dag_versioning on/off comparison at max size")
    ap.add_argument("--no-cprofile", action="store_true",
                    help="Skip cProfile (phase timers only). Absolute times match the unprofiled bench better.")
    a = ap.parse_args()
    sizes = [int(x) for x in a.sizes.split(",") if x.strip()]

    if a.with_orjson:
        check = subprocess.run([str(PY), "-c", "import orjson"], capture_output=True)
        if check.returncode != 0:
            subprocess.run(["uv", "pip", "install", "-q", "--python", str(PY), "orjson"], check=True)

    rows = run_matrix(
        sizes, a.rounds, a.tag, a.import_timeout, a.with_orjson, cprofile=not a.no_cprofile,
    )
    summary = ROOT / "results" / f"profile-{a.tag}.md"
    write_summary(rows, summary, a.tag)
    if a.hotspot_experiment:
        maybe_hotspot_experiment(sizes, a.tag, a.import_timeout)


if __name__ == "__main__":
    main()
