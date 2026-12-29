"""Profile one DagBag parse with phase timers and optional cProfile.

Env (same as parse_once.py, plus):
  BENCH_PROFILE_DIR     directory for cProfile .pstats / text dumps (optional)
  BENCH_PROFILE_LABEL   filename stem for profile artifacts
  BENCH_PHASES          if "1" (default), monkey-patch Cosmos for phase timing
"""
from __future__ import annotations

import cProfile
import functools
import hashlib
import io
import json
import logging
import os
import pstats
import resource
import sys
import tempfile
import time
from collections import defaultdict
from pathlib import Path
from typing import Any, Callable


class _Collector(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        try:
            self.lines.append(record.getMessage())
        except Exception:  # pragma: no cover
            pass


class PhaseTimer:
    def __init__(self) -> None:
        self.totals: dict[str, float] = defaultdict(float)
        self.counts: dict[str, int] = defaultdict(int)

    def add(self, name: str, seconds: float) -> None:
        self.totals[name] += seconds
        self.counts[name] += 1

    def wrap(self, name: str, fn: Callable[..., Any]) -> Callable[..., Any]:
        timer = self

        @functools.wraps(fn)
        def _wrapped(*args: Any, **kwargs: Any) -> Any:
            t0 = time.perf_counter()
            try:
                return fn(*args, **kwargs)
            finally:
                timer.add(name, time.perf_counter() - t0)

        return _wrapped

    def as_dict(self) -> dict[str, Any]:
        return {
            name: {"s": round(self.totals[name], 6), "n": self.counts[name]}
            for name in sorted(self.totals)
        }


def _install_phase_hooks(timer: PhaseTimer) -> None:
    """Monkey-patch Cosmos entry points used during DAG parse."""
    import json as std_json

    import cosmos.airflow.graph as airflow_graph
    import cosmos.cache as cosmos_cache
    import cosmos.converter as converter
    import cosmos.dbt.graph as dbt_graph
    import cosmos.versioning as versioning

    # --- JSON load vs DbtNode build inside parse_dbt_ls_output ---
    _orig_parse_ls = dbt_graph.parse_dbt_ls_output
    _orig_json_loads = std_json.loads

    def parse_dbt_ls_output(project_path, ls_stdout):  # type: ignore[no-untyped-def]
        json_s = 0.0
        json_n = 0

        def timed_loads(s, *a, **kw):  # type: ignore[no-untyped-def]
            nonlocal json_s, json_n
            t0 = time.perf_counter()
            try:
                return _orig_json_loads(s, *a, **kw)
            finally:
                json_s += time.perf_counter() - t0
                json_n += 1

        t0 = time.perf_counter()
        prev = std_json.loads
        std_json.loads = timed_loads  # type: ignore[assignment]
        # Cosmos graph.py binds `json` at import; patch that name too.
        dbt_graph.json.loads = timed_loads  # type: ignore[attr-defined]
        try:
            return _orig_parse_ls(project_path, ls_stdout)
        finally:
            std_json.loads = prev  # type: ignore[assignment]
            dbt_graph.json.loads = prev  # type: ignore[attr-defined]
            total = time.perf_counter() - t0
            timer.totals["json_load"] += json_s
            timer.counts["json_load"] += json_n
            timer.add("dbt_node_parse", max(total - json_s, 0.0))
            timer.add("parse_dbt_ls_output", total)

    dbt_graph.parse_dbt_ls_output = parse_dbt_ls_output  # type: ignore[assignment]

    # Manifest load: split ObjectStoragePath/file read from JSON parse (std json or orjson).
    if hasattr(dbt_graph.DbtGraph, "_load_manifest_from_file"):
        _orig_load_manifest = dbt_graph.DbtGraph._load_manifest_from_file

        def _load_manifest_from_file(self, manifest_path):  # type: ignore[no-untyped-def]
            from cosmos import settings as _settings

            try:
                import orjson as _orjson
            except ImportError:
                _orjson = None

            if _settings.enable_orjson_parser and _orjson:
                open_mode, parse_function = "rb", _orjson.loads
                decode_errors: tuple[type[BaseException], ...] = (_orjson.JSONDecodeError,)
            elif _settings.enable_orjson_parser:
                raise dbt_graph.CosmosLoadDbtException("orjson is not installed. Install it with: pip install orjson")
            else:
                open_mode, parse_function = "r", std_json.loads
                decode_errors = (std_json.JSONDecodeError, UnicodeDecodeError)

            try:
                t_open = time.perf_counter()
                if os.environ.get("BENCH_MANIFEST_PATHLIB") == "1":
                    # Hotspot probe: bypass Airflow ObjectStoragePath for a local file.
                    with Path(str(manifest_path)).open(open_mode) as fp:
                        content = fp.read()
                else:
                    with manifest_path.open(open_mode) as fp:
                        content = fp.read()
                timer.add("manifest_file_read", time.perf_counter() - t_open)
                if not content or (isinstance(content, str) and content.isspace()):
                    raise dbt_graph.CosmosLoadDbtException(
                        f"Failed to load dbt manifest at `{manifest_path}`: file is empty"
                    )
                t_parse = time.perf_counter()
                manifest = parse_function(content)
                parse_dt = time.perf_counter() - t_parse
                timer.add("json_load", parse_dt)
                timer.add("manifest_json_parse", parse_dt)
            except decode_errors as e:
                raise dbt_graph.CosmosLoadDbtException(
                    f"Failed to load dbt manifest at `{manifest_path}`: file is not valid JSON ({e})"
                ) from e

            if manifest is None:
                return {}
            if not isinstance(manifest, dict):
                raise dbt_graph.CosmosLoadDbtException(
                    f"Invalid dbt manifest file `{manifest_path}`: expected top-level JSON object, "
                    f"got {type(manifest).__name__}"
                )
            return manifest

        _ = _orig_load_manifest  # retained for clarity; we reimplement with split timers
        dbt_graph.DbtGraph._load_manifest_from_file = _load_manifest_from_file  # type: ignore[method-assign]

    if hasattr(dbt_graph.DbtGraph, "_load_nodes_from_manifest_data"):
        dbt_graph.DbtGraph._load_nodes_from_manifest_data = timer.wrap(  # type: ignore[method-assign]
            "dbt_node_parse",
            dbt_graph.DbtGraph._load_nodes_from_manifest_data,
        )
    if hasattr(dbt_graph.DbtGraph, "_apply_manifest_node_selection"):
        dbt_graph.DbtGraph._apply_manifest_node_selection = timer.wrap(  # type: ignore[method-assign]
            "selection",
            dbt_graph.DbtGraph._apply_manifest_node_selection,
        )

    dbt_graph.DbtGraph.update_node_dependency = timer.wrap(  # type: ignore[method-assign]
        "update_node_dependency",
        dbt_graph.DbtGraph.update_node_dependency,
    )
    dbt_graph.DbtGraph.load = timer.wrap("dbt_graph_load", dbt_graph.DbtGraph.load)  # type: ignore[method-assign]
    if hasattr(dbt_graph.DbtGraph, "get_dbt_ls_cache"):
        dbt_graph.DbtGraph.get_dbt_ls_cache = timer.wrap(  # type: ignore[method-assign]
            "dbt_ls_cache_read",
            dbt_graph.DbtGraph.get_dbt_ls_cache,
        )
    if hasattr(dbt_graph.DbtGraph, "load_via_dbt_ls_cache"):
        dbt_graph.DbtGraph.load_via_dbt_ls_cache = timer.wrap(  # type: ignore[method-assign]
            "load_via_dbt_ls_cache",
            dbt_graph.DbtGraph.load_via_dbt_ls_cache,
        )

    # Patch every module-local binding: `from cosmos.versioning import _create_folder_version_hash`.
    _hash = timer.wrap("project_folder_hash", versioning._create_folder_version_hash)
    versioning._create_folder_version_hash = _hash  # type: ignore[assignment]
    cosmos_cache._create_folder_version_hash = _hash  # type: ignore[attr-defined]
    converter._create_folder_version_hash = _hash  # type: ignore[attr-defined]

    if hasattr(cosmos_cache, "_calculate_dbt_ls_cache_current_version"):
        # graph.py uses `from cosmos import cache` then cache._calculate_...
        cosmos_cache._calculate_dbt_ls_cache_current_version = timer.wrap(  # type: ignore[assignment]
            "cache_version_calc",
            cosmos_cache._calculate_dbt_ls_cache_current_version,
        )

    # Airflow graph: task construction vs dependency wiring (module-global names).
    if hasattr(airflow_graph, "generate_task_or_group"):
        airflow_graph.generate_task_or_group = timer.wrap(  # type: ignore[assignment]
            "task_construction",
            airflow_graph.generate_task_or_group,
        )
    if hasattr(airflow_graph, "_add_test_tasks"):
        airflow_graph._add_test_tasks = timer.wrap(  # type: ignore[assignment]
            "task_construction",
            airflow_graph._add_test_tasks,
        )
    if hasattr(airflow_graph, "create_airflow_task_dependencies"):
        airflow_graph.create_airflow_task_dependencies = timer.wrap(  # type: ignore[assignment]
            "dependency_wiring",
            airflow_graph.create_airflow_task_dependencies,
        )
    _build = timer.wrap("build_airflow_graph", airflow_graph.build_airflow_graph)
    airflow_graph.build_airflow_graph = _build  # type: ignore[assignment]
    # converter.py did `from cosmos.airflow.graph import build_airflow_graph`
    converter.build_airflow_graph = _build  # type: ignore[attr-defined]


def _dump_cprofile(profiler: cProfile.Profile, out_dir: Path, label: str) -> dict[str, str]:
    out_dir.mkdir(parents=True, exist_ok=True)
    pstats_path = out_dir / f"{label}.pstats"
    text_path = out_dir / f"{label}-cprofile.txt"
    profiler.dump_stats(str(pstats_path))
    buf = io.StringIO()
    stats = pstats.Stats(profiler, stream=buf)
    stats.strip_dirs().sort_stats("cumulative")
    stats.print_stats(60)
    buf.write("\n\n=== tottime top 40 ===\n\n")
    stats.sort_stats("tottime").print_stats(40)
    text_path.write_text(buf.getvalue())
    return {"pstats": str(pstats_path), "cprofile_txt": str(text_path)}


def _isolated_json_bench(manifest: Path | None, ls_text: str | None) -> dict[str, Any]:
    """Time raw JSON parse of the same inputs Cosmos would load (outside DagBag)."""
    out: dict[str, Any] = {}
    try:
        import orjson
    except ImportError:
        orjson = None  # type: ignore[assignment]

    if manifest and manifest.exists():
        raw_b = manifest.read_bytes()
        raw_s = raw_b.decode("utf-8")
        t0 = time.perf_counter()
        json.loads(raw_s)
        out["manifest_std_json_s"] = round(time.perf_counter() - t0, 6)
        out["manifest_bytes"] = len(raw_b)
        if orjson is not None:
            t0 = time.perf_counter()
            orjson.loads(raw_b)
            out["manifest_orjson_s"] = round(time.perf_counter() - t0, 6)

    if ls_text is not None:
        # Same shape as parse_dbt_ls_output: one json.loads per non-empty line
        lines = [ln for ln in ls_text.split("\n") if ln.strip()]
        t0 = time.perf_counter()
        for ln in lines:
            try:
                json.loads(ln)
            except json.JSONDecodeError:
                pass
        out["ls_lines_std_json_s"] = round(time.perf_counter() - t0, 6)
        out["ls_lines"] = len(lines)
        out["ls_bytes"] = len(ls_text.encode())
        if orjson is not None:
            t0 = time.perf_counter()
            for ln in lines:
                try:
                    orjson.loads(ln)
                except Exception:
                    pass
            out["ls_lines_orjson_s"] = round(time.perf_counter() - t0, 6)
    return out


def main() -> None:
    dag_file = Path(sys.argv[1])
    dbt_log = Path(tempfile.mkstemp(prefix="dbtcalls-")[1])
    os.environ["BENCH_DBT_LOG"] = str(dbt_log)
    profile_dir = Path(os.environ["BENCH_PROFILE_DIR"]) if os.environ.get("BENCH_PROFILE_DIR") else None
    label = os.environ.get("BENCH_PROFILE_LABEL", "profile")
    do_phases = os.environ.get("BENCH_PHASES", "1") != "0"
    do_cprofile = os.environ.get("BENCH_CPROFILE", "1") != "0"

    from airflow.dag_processing.dagbag import DagBag  # noqa: E402
    import cosmos  # noqa: F401,E402
    from cosmos import settings as cs

    timer = PhaseTimer()
    if do_phases:
        _install_phase_hooks(timer)

    collector = _Collector()
    for name in ("cosmos", "airflow.task.cosmos"):
        lg = logging.getLogger(name)
        lg.addHandler(collector)
        lg.setLevel(logging.INFO)

    # Isolated JSON timing (same files Cosmos will read) before DagBag, so it is not
    # billed to parse_s. For ls-cache warm we read the Variable after a prior cold parse.
    isolated: dict[str, Any] = {}
    manifest = Path(os.environ.get("BENCH_MANIFEST", ""))
    ls_path = Path(os.environ.get("BENCH_DBT_LS_PATH", ""))
    ls_text = ls_path.read_text() if ls_path.exists() else None
    # Prefer the live cache Variable contents when present (warm ls-cache path).
    cache_ls: str | None = None
    try:
        from airflow.models import Variable as AFVar

        dag_id = os.environ.get("BENCH_DAG_ID", "")
        raw = AFVar.get(f"cosmos_cache__{dag_id}", default_var=None) if dag_id else None
        if raw:
            payload = json.loads(raw) if isinstance(raw, str) else raw
            cache_ls = payload.get("dbt_ls")
    except Exception:
        cache_ls = None
    isolated = _isolated_json_bench(
        manifest if manifest.exists() else None,
        cache_ls if cache_ls is not None else ls_text,
    )

    child_base = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024
    rss_base = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024

    profiler = cProfile.Profile() if do_cprofile else None
    t0 = time.perf_counter()
    if profiler:
        profiler.enable()
    bag = DagBag(dag_folder=str(dag_file), safe_mode=False)
    if profiler:
        profiler.disable()
    parse_s = time.perf_counter() - t0

    rss_peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    child_peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024

    profile_paths: dict[str, str] = {}
    if profiler and profile_dir is not None:
        profile_paths = _dump_cprofile(profiler, profile_dir, label)

    calls = [ln for ln in dbt_log.read_text().splitlines() if ln.strip()]
    dbt_log.unlink(missing_ok=True)
    msgs = collector.lines
    hit = any("Cache hit for" in m for m in msgs)
    ls_cache_on = bool(cs.enable_cache and cs.enable_cache_dbt_ls)
    miss = ls_cache_on and any("Cache miss for" in m for m in msgs)
    skipped = not ls_cache_on
    dags = list(bag.dags.values())
    task_ids = sorted(f"{t.task_id}:{type(t).__name__}" for d in dags for t in d.tasks)
    edge_pairs = sorted(
        f"{u}->{t.task_id}"
        for d in dags
        for t in d.tasks
        for u in sorted(getattr(t, "upstream_task_ids", ()) or ())
    )

    phases = timer.as_dict()
    # Cosmos logs converter-level parse vs build totals; recover them from the collector.
    cosmos_parse_s = None
    cosmos_build_s = None
    for m in msgs:
        if "to parse the dbt project for DAG" in m:
            try:
                cosmos_parse_s = float(m.split("It took ", 1)[1].split("s ", 1)[0].rstrip("g"))
            except (IndexError, ValueError):
                pass
        if "to build the Airflow DAG" in m:
            try:
                cosmos_build_s = float(m.split("It took ", 1)[1].split("s ", 1)[0].rstrip("g"))
            except (IndexError, ValueError):
                pass

    json_s = phases.get("json_load", {}).get("s", 0.0)
    file_read_s = phases.get("manifest_file_read", {}).get("s", 0.0)
    node_s = phases.get("dbt_node_parse", {}).get("s", 0.0)
    select_s = phases.get("selection", {}).get("s", 0.0)
    dep_node_s = phases.get("update_node_dependency", {}).get("s", 0.0)
    task_s = phases.get("task_construction", {}).get("s", 0.0)
    wire_s = phases.get("dependency_wiring", {}).get("s", 0.0)
    hash_s = phases.get("project_folder_hash", {}).get("s", 0.0)
    cache_ver_s = phases.get("cache_version_calc", {}).get("s", 0.0)
    graph_load_s = phases.get("dbt_graph_load", {}).get("s", 0.0)
    build_s = phases.get("build_airflow_graph", {}).get("s", 0.0)
    converter_s = (
        round(cosmos_parse_s + cosmos_build_s, 6)
        if cosmos_parse_s is not None and cosmos_build_s is not None
        else None
    )
    accounted = json_s + node_s + select_s + dep_node_s + task_s + wire_s
    cosmos_render_s = round(
        (converter_s - json_s) if converter_s is not None else (node_s + select_s + dep_node_s + task_s + wire_s),
        6,
    )
    dagbag_other_s = round(max(parse_s - converter_s, 0.0), 6) if converter_s is not None else None

    out = {
        "parse_s": round(parse_s, 4),
        "dags": len(dags),
        "tasks": sum(len(d.tasks) for d in dags),
        "tasks_sha": hashlib.sha256("\n".join(task_ids).encode()).hexdigest()[:12],
        "edges": len(edge_pairs),
        "edges_sha": hashlib.sha256("\n".join(edge_pairs).encode()).hexdigest()[:12],
        "import_errors": {k: v[-400:] for k, v in bag.import_errors.items()},
        "dbt_calls": len(calls),
        "dbt_ls_calls": sum(1 for c in calls if " ls " in f" {c.split(' ', 1)[1]} "),
        "cache": "hit" if hit else ("miss" if miss else ("off" if skipped else "n/a")),
        "rss_base_mb": round(rss_base, 1),
        "rss_peak_mb": round(rss_peak, 1),
        "child_peak_mb": round(child_peak, 1) if child_peak > child_base else 0.0,
        "enable_orjson_parser": bool(cs.enable_orjson_parser),
        "phases": phases,
        "rollups": {
            "json_load_s": json_s,
            "manifest_file_read_s": file_read_s,
            "dbt_node_parse_s": node_s,
            "selection_s": select_s,
            "update_node_dependency_s": dep_node_s,
            "task_construction_s": task_s,
            "dependency_wiring_s": wire_s,
            "project_folder_hash_s": hash_s,
            "cache_version_calc_s": cache_ver_s,
            "dbt_graph_load_s": graph_load_s,
            "build_airflow_graph_s": build_s,
            "cosmos_parse_project_s": cosmos_parse_s,
            "cosmos_build_dag_s": cosmos_build_s,
            "converter_init_s": converter_s,
            "cosmos_render_excl_json_s": cosmos_render_s,
            "dagbag_minus_converter_s": dagbag_other_s,
            "phase_sum_excl_overlap_s": round(accounted, 6),
        },
        "isolated_json": isolated,
        "profile_paths": profile_paths,
        "cosmos_msgs": [m[:300] for m in msgs if "Cosmos performance" in m][:30],
    }
    print("BENCH_RESULT " + json.dumps(out))


if __name__ == "__main__":
    main()
