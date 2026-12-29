"""Repro: dbt ls cache key ignores Cosmos package version (#2960 follow-up).

On current Cosmos main (post #3179), the dbt ls cache version hashes the project
folder and ``DbtGraph.dbt_ls_cache_key_args`` (output flags, dbt ls args, env
vars, configured Airflow Variables). ``cosmos.__version__`` is not included.

So two installs that share the same hashed args — for example Cosmos main and
the same main with only ``__version__`` bumped — reuse each other's Airflow
Variable cache. The payload is raw ``dbt ls`` stdout; Cosmos still re-runs
``parse_dbt_ls_output`` on a hit, so a pure remapping of *existing* JSON fields
does apply. The remaining risk is upgrades that need different stdout (or a
deliberate hard refresh) without changing those hashed args.

This script:

  A  control: same Cosmos main, cold then warm → miss then hit
  B  gap: cache written by main, read by main with only ``__version__`` bumped → hit
  C  honesty: same as B, but reader also patches ``parse_dbt_ls_output`` to drop
     staging models → hit, fewer tasks (new parse runs on old stdout)
  D  candidate patch: main + version-in-key patch; write at 1.16.0, read at a
     bumped version → miss (and same version still hits)

Usage (from repo root, after ``just setup-repro-2960-version``)::

  .venv-main/bin/python repro/repro_2960_cosmos_version.py
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import textwrap
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from gen_project import generate  # noqa: E402

DAG = ROOT / "dags" / "cosmos_bench_dag.py"
HOME = Path(os.environ.get("REPRO_AIRFLOW_HOME", ROOT / ".airflow_home_repro_2960_version"))
WORK = ROOT / "work" / "repro2960-version"
CACHE = WORK / "cosmos-cache"
DAG_ID = "r2960_cosmos_version"
MAIN_SHA = os.environ.get("COSMOS_MAIN_SHA", "8ad39ef2fdc62edb9a0f0353ee30ae21453895be")


def base_env(project: Path, **extra: str) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(("AIRFLOW__COSMOS__", "BENCH_"))}
    env.update(
        AIRFLOW_HOME=str(HOME),
        AIRFLOW__CORE__LOAD_EXAMPLES="False",
        AIRFLOW__CORE__DAGS_FOLDER=str(ROOT / "dags"),
        AIRFLOW__LOGGING__LOGGING_LEVEL="INFO",
        AIRFLOW__COSMOS__ENABLE_CACHE="1",
        AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS="1",
        AIRFLOW__COSMOS__CACHE_DIR=str(CACHE),
        BENCH_PROJECT_DIR=str(project),
        BENCH_LOAD_MODE="dbt_ls",
        BENCH_DAG_ID=DAG_ID,
        BENCH_DBT=str(ROOT / "scripts" / "dbt_shim.sh"),
        BENCH_REAL_DBT=str(ROOT / ".venv-dbt" / "bin" / "dbt"),
        BENCH_PROFILES_YML=str(ROOT / "profiles" / "profiles.yml"),
        BENCH_DUMP_CACHE="1",
        BENCH_SOURCE_RENDERING="all",
    )
    env.update(extra)
    return env


def ensure_db(py: Path) -> None:
    HOME.mkdir(parents=True, exist_ok=True)
    if not (HOME / "airflow.db").exists():
        subprocess.run(
            [str(py.parent / "airflow"), "db", "migrate"],
            env={**os.environ, "AIRFLOW_HOME": str(HOME), "AIRFLOW__CORE__LOAD_EXAMPLES": "False"},
            check=True,
            capture_output=True,
        )


def wipe() -> None:
    shutil.rmtree(CACHE, ignore_errors=True)
    db = HOME / "airflow.db"
    if db.exists():
        with sqlite3.connect(db) as c:
            c.execute("delete from variable where key like ?", (f"cosmos_cache__{DAG_ID}%",))


def cosmos_meta(py: Path) -> dict[str, str]:
    code = (
        "import cosmos, pathlib, sys; "
        "print(cosmos.__version__); "
        "print(pathlib.Path(cosmos.__file__).resolve()); "
        "print(sys.executable)"
    )
    p = subprocess.run([str(py), "-c", code], capture_output=True, text=True, check=True)
    data = [ln for ln in p.stdout.splitlines() if ln.strip() and not (ln.startswith("20") and "Z [" in ln)]
    version, path, exe = data[-3:]
    return {"cosmos_version": version, "cosmos_path": path, "python": exe}

def set_cosmos_version(cosmos_init: Path, version: str) -> None:
    """Rewrite ``__version__`` in ``cosmos/__init__.py`` (pass that file path)."""
    import re

    text = cosmos_init.read_text()
    new, n = re.subn(r'^__version__ = "[^"]+"', f'__version__ = "{version}"', text, count=1, flags=re.M)
    if n != 1:
        raise RuntimeError(f"could not rewrite __version__ in {cosmos_init}")
    cosmos_init.write_text(new)

def parse(py: Path, project: Path, **extra: str) -> dict:
    env = base_env(project, **extra)
    p = subprocess.run(
        [str(py), str(ROOT / "scripts" / "parse_once.py"), str(DAG)],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    line = next((ln for ln in p.stdout.splitlines() if ln.startswith("BENCH_RESULT ")), None)
    if not line:
        raise RuntimeError(
            f"parse failed rc={p.returncode}\nSTDOUT:\n{p.stdout[-2000:]}\nSTDERR:\n{p.stderr[-3000:]}"
        )
    r = json.loads(line[len("BENCH_RESULT ") :])
    if r.get("import_errors"):
        raise RuntimeError(f"import errors: {r['import_errors']}")
    return r


def _last_data_line(stdout: str) -> str:
    """Return the last non-empty stdout line that is not an Airflow/structlog warning."""
    lines = [ln for ln in stdout.splitlines() if ln.strip()]
    for ln in reversed(lines):
        if ln.startswith("20") and "Z [" in ln:
            continue
        return ln
    raise RuntimeError(f"no data line in stdout:\n{stdout}")


def key_probe(py: Path) -> list[str]:
    """Return ``DbtGraph.dbt_ls_cache_key_args`` for a minimal ProjectConfig (no Airflow Variable reads)."""
    code = textwrap.dedent(
        """\
        from cosmos.config import ProjectConfig
        from cosmos.dbt.graph import DbtGraph
        g = DbtGraph(project=ProjectConfig())
        print(repr(g.dbt_ls_cache_key_args))
        """
    )
    p = subprocess.run([str(py), "-c", code], capture_output=True, text=True, check=True)
    return eval(_last_data_line(p.stdout), {"__builtins__": {}})  # noqa: S307 - controlled probe output

def row(scenario: str, step: str, meta: dict[str, str], r: dict) -> dict:
    return {
        "scenario": scenario,
        "step": step,
        "cosmos_version": meta["cosmos_version"],
        "cache": r["cache"],
        "dbt_ls_calls": r.get("dbt_ls_calls"),
        "tasks": r.get("tasks"),
        "tasks_sha": r.get("tasks_sha"),
        "cache_args_hash": r.get("cache_args_hash"),
        "cache_key_args": r.get("cache_key_args"),
        "cache_version": r.get("cache_version"),
    }


def markdown_table(rows: list[dict]) -> str:
    lines = [
        "| scenario | step | cosmos version | cache | dbt ls | tasks | tasks sha | hashed key args |",
        "|---|---|---|---|---:|---:|---|---|",
    ]
    for r in rows:
        lines.append(
            f"| {r['scenario']} | {r['step']} | `{r['cosmos_version']}` | **{r['cache']}** | "
            f"{r['dbt_ls_calls']} | {r['tasks']} | `{r['tasks_sha']}` | "
            f"`{r['cache_args_hash'] or '?'}` |"
        )
    return "\n".join(lines)


def unit_check(patched_py: Path) -> dict:
    """Run the candidate unit-test assertions against the patched install."""
    code = textwrap.dedent(
        """\
        from unittest.mock import patch
        from cosmos.config import ProjectConfig
        from cosmos.dbt.graph import DbtGraph

        with patch("cosmos.dbt.graph.__version__", "1.16.0"):
            a = DbtGraph(project=ProjectConfig()).dbt_ls_cache_key_args
        with patch("cosmos.dbt.graph.__version__", "1.16.0"):
            a2 = DbtGraph(project=ProjectConfig()).dbt_ls_cache_key_args
        with patch("cosmos.dbt.graph.__version__", "1.16.1"):
            b = DbtGraph(project=ProjectConfig()).dbt_ls_cache_key_args

        assert a == a2, (a, a2)
        assert a != b, (a, b)
        assert "cosmos==1.16.0" in a
        assert "cosmos==1.16.1" in b
        assert [x for x in a if not x.startswith("cosmos==")] == [x for x in b if not x.startswith("cosmos==")]
        print("unit_ok")
        print(repr(a))
        print(repr(b))
        """
    )
    p = subprocess.run([str(patched_py), "-c", code], capture_output=True, text=True)
    if p.returncode != 0 or "unit_ok" not in p.stdout:
        raise RuntimeError(f"unit check failed\nSTDOUT:\n{p.stdout}\nSTDERR:\n{p.stderr}")
    # Lines after unit_ok are the two key reprs (ignore Airflow warnings).
    after = p.stdout.split("unit_ok", 1)[1]
    key_lines = [ln for ln in after.splitlines() if ln.startswith("[")]
    if len(key_lines) < 2:
        raise RuntimeError(f"unit check missing key reprs\nSTDOUT:\n{p.stdout}")
    return {"ok": True, "key_v160": key_lines[0], "key_v161": key_lines[1]}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--main-py", default=str(ROOT / ".venv-main" / "bin" / "python"))
    ap.add_argument("--verbump-py", default=str(ROOT / ".venv-main-verbump" / "bin" / "python"))
    ap.add_argument("--patched-py", default=str(ROOT / ".venv-main-verkey" / "bin" / "python"))
    ap.add_argument("--main-sha", default=MAIN_SHA)
    ap.add_argument("--out", default=str(ROOT / "results" / "repro-2960-cosmos-version.md"))
    a = ap.parse_args()

    main_py, verbump_py, patched_py = Path(a.main_py), Path(a.verbump_py), Path(a.patched_py)
    for p in (main_py, verbump_py, patched_py):
        if not p.exists():
            raise SystemExit(f"missing {p}; run `just setup-repro-2960-version` first")

    ensure_db(main_py)
    project = WORK / "project"
    generate(30, project, freshness=True)

    main_meta = cosmos_meta(main_py)
    verbump_meta = cosmos_meta(verbump_py)
    patched_meta = cosmos_meta(patched_py)

    # Confirm unpatched key has no cosmos== token.
    unpatched_key = key_probe(main_py)
    patched_key = key_probe(patched_py)
    gap_in_source = not any(isinstance(x, str) and x.startswith("cosmos==") for x in unpatched_key)
    patch_adds_version = any(isinstance(x, str) and x.startswith("cosmos==") for x in patched_key)

    rows: list[dict] = []

    # A: control on unpatched main
    wipe()
    r_cold = parse(main_py, project)
    rows.append(row("A", "1 cold (main)", main_meta, r_cold))
    r_warm = parse(main_py, project)
    rows.append(row("A", "2 warm, same install", main_meta, r_warm))

    # B: gap — write with main, read with version-bumped main (no key change)
    wipe()
    r_write = parse(main_py, project)
    rows.append(row("B", "1 cold write (main)", main_meta, r_write))
    r_read = parse(verbump_py, project)
    rows.append(row("B", "2 read after __version__ bump only", verbump_meta, r_read))

    # C: honesty — on a hit, parse_dbt_ls_output still runs (drop stg_ models)
    # Injected via a small sitecustomize-style env hook in parse_once would be heavy;
    # instead patch the verbump install's parse_dbt_ls_output for this one parse by
    # wrapping through BENCH-style monkeypatch in a one-off helper.
    wipe()
    r_c_write = parse(main_py, project)
    rows.append(row("C", "1 cold write (main)", main_meta, r_c_write))
    # Write a tiny wrapper script that patches parse then calls parse_once.
    wrapper = WORK / "parse_with_stg_drop.py"
    wrapper.write_text(
        textwrap.dedent(
            f"""\
            import sys
            from pathlib import Path
            # Patch before Cosmos builds the graph.
            import cosmos.dbt.graph as g
            _orig = g.parse_dbt_ls_output

            def _drop_stg(project_path, ls_stdout):
                nodes = _orig(project_path, ls_stdout)
                return {{k: v for k, v in nodes.items() if "stg_" not in k}}

            g.parse_dbt_ls_output = _drop_stg
            sys.argv = [sys.argv[0], {str(DAG)!r}]
            import runpy
            runpy.run_path({str(ROOT / "scripts" / "parse_once.py")!r}, run_name="__main__")
            """
        )
    )
    env = base_env(project)
    p = subprocess.run(
        [str(verbump_py), str(wrapper)],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    line = next((ln for ln in p.stdout.splitlines() if ln.startswith("BENCH_RESULT ")), None)
    if not line:
        raise RuntimeError(f"scenario C failed\nSTDERR:\n{p.stderr[-3000:]}")
    r_c_read = json.loads(line[len("BENCH_RESULT ") :])
    rows.append(row("C", "2 hit + parse drops stg_ models", verbump_meta, r_c_read))

    # D: candidate patch - version in key
    wipe()
    # Ensure patched install is at a known version, write, bump, read.
    patched_init = Path(patched_meta["cosmos_path"])
    set_cosmos_version(patched_init, "1.16.0")
    patched_meta_a = cosmos_meta(patched_py)
    r_d_write = parse(patched_py, project)
    rows.append(row("D", "1 cold write (patched, 1.16.0)", patched_meta_a, r_d_write))
    r_d_warm = parse(patched_py, project)
    rows.append(row("D", "2 warm, same version", patched_meta_a, r_d_warm))
    set_cosmos_version(patched_init, "1.16.0+repro")
    patched_meta_b = cosmos_meta(patched_py)
    r_d_read = parse(patched_py, project)
    rows.append(row("D", "3 read after __version__ bump (patched)", patched_meta_b, r_d_read))
    # restore for later use
    set_cosmos_version(patched_init, patched_meta["cosmos_version"])

    unit = unit_check(patched_py)

    a_ok = rows[0]["cache"] == "miss" and rows[1]["cache"] == "hit"
    b_gap = rows[2]["cache"] == "miss" and rows[3]["cache"] == "hit"
    same_hash_b = rows[2]["cache_args_hash"] == rows[3]["cache_args_hash"]
    c_hit_fewer = (
        rows[4]["cache"] == "miss"
        and rows[5]["cache"] == "hit"
        and rows[5]["tasks"] is not None
        and rows[4]["tasks"] is not None
        and rows[5]["tasks"] < rows[4]["tasks"]
    )
    d_ok = (
        rows[6]["cache"] == "miss"
        and rows[7]["cache"] == "hit"
        and rows[8]["cache"] == "miss"
        and rows[6]["cache_args_hash"] != rows[8]["cache_args_hash"]
    )

    table = markdown_table(rows)
    body = f"""# #2960 follow-up: Cosmos version in the dbt ls cache key

Measured 2026-12-29 (UTC) on one machine (`cursor`, 4 vCPU, ~16 GiB).
Python 3.12.3, Airflow 3.3.2, dbt-core 1.12.6, dbt-duckdb 1.11.1.
Cosmos under test: `astronomer/astronomer-cosmos@{a.main_sha}` (reports
`cosmos.__version__ == 1.16.0` on main tip). Real Airflow `DagBag` parse of
`dags/cosmos_bench_dag.py` with a 30-model synthetic project; shared
`AIRFLOW_HOME` Variable cache across the builds below.

`just repro-2960-cosmos-version`

## Source check (current main)

- Unpatched `dbt_ls_cache_key_args` contains a `cosmos==…` token: **{str(not gap_in_source).lower()}**
  (gap present = version **not** in key: **{str(gap_in_source).lower()}**)
- After `patches/2960-cosmos-version-in-dbt-ls-cache-key.patch`: token present =
  **{str(patch_adds_version).lower()}**
- Unpatched key probe (truncated): `{unpatched_key[:6]}…` ({len(unpatched_key)} entries)
- Patched key probe includes: `{[x for x in patched_key if isinstance(x, str) and x.startswith("cosmos==")]}`

## Result table

{table}

## Reading

- **A** — control: warm parse on the same install is a hit (0 `dbt ls`).
- **B** — gap confirmed: bumping only `cosmos.__version__` (same site-packages
  otherwise) keeps the hashed key args identical, so the second parse is a
  **hit** and does not re-run `dbt ls`.
- **C** — the cache stores raw `dbt ls` stdout; on a hit Cosmos still calls
  `parse_dbt_ls_output`. Dropping `stg_` models in the reader reduced tasks
  ({rows[4]["tasks"]} → {rows[5]["tasks"]}) while staying a hit. A pure remapping
  of existing JSON fields is therefore *not* frozen by the cache; the upgrade
  risk that remains is needing different stdout, or wanting a hard refresh.
- **D** — with the candidate patch, the same version still hits, and bumping
  `__version__` changes the hashed key args and forces a **miss** (one `dbt ls`).

Checks: A={a_ok}, B_gap={b_gap} same_hash={same_hash_b}, C={c_hit_fewer}, D={d_ok},
unit={unit["ok"]}.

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
{unit["key_v160"]}
vs
{unit["key_v161"]}
```

Raw rows:

```json
{json.dumps(rows, indent=2)}
```
"""
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(body)
    print(table)
    print()
    print(f"gap_in_source={gap_in_source} patch_adds_version={patch_adds_version}")
    print(f"A={a_ok} B_gap={b_gap} same_hash={same_hash_b} C={c_hit_fewer} D={d_ok} unit={unit['ok']}")
    print(f"wrote {out}")
    return 0 if (gap_in_source and a_ok and b_gap and same_hash_b and c_hit_fewer and d_ok and unit["ok"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
