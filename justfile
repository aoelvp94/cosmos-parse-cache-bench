# Cosmos parse/cache benchmark. Everything runs locally; no cloud credentials needed.
set shell := ["bash", "-euo", "pipefail", "-c"]

airflow_version := "3.3.2"
cosmos_version := "1.16.0"
dbt_core_version := "1.12.6"
dbt_duckdb_version := "1.11.1"
py := "3.12"
constraints := "https://raw.githubusercontent.com/apache/airflow/constraints-" + airflow_version + "/constraints-" + py + ".txt"
export AIRFLOW_HOME := justfile_directory() / ".airflow_home"
export AIRFLOW__CORE__LOAD_EXAMPLES := "False"

default:
    @just --list

# Airflow + Cosmos venv (.venv) and a separate dbt venv (.venv-dbt), plus a SQLite metadata DB
setup:
    uv venv -q .venv --python {{py}}
    uv pip install -q --python .venv/bin/python "apache-airflow=={{airflow_version}}" "astronomer-cosmos=={{cosmos_version}}" -c {{constraints}}
    uv venv -q .venv-dbt --python {{py}}
    uv pip install -q --python .venv-dbt/bin/python "dbt-core=={{dbt_core_version}}" "dbt-duckdb=={{dbt_duckdb_version}}"
    .venv/bin/airflow db migrate > /dev/null
    @just versions

# Extra venv with Cosmos from a git ref, e.g. `just setup-ref pr3179 sohailshk/astronomer-cosmos 5056f94...`
setup-ref name repo sha:
    uv venv -q .venv-{{name}} --python {{py}}
    uv pip install -q --python .venv-{{name}}/bin/python "apache-airflow=={{airflow_version}}" -c {{constraints}}
    uv pip install -q --python .venv-{{name}}/bin/python "astronomer-cosmos @ git+https://github.com/{{repo}}@{{sha}}"

# The three Cosmos builds used in the repros: main at the PR base, PR #3179 (#2960), PR #3136 (#2739)
setup-prs:
    just setup-ref main astronomer/astronomer-cosmos 131cf3a72192987376622587538fde6e12368ba4
    just setup-ref pr3179 sohailshk/astronomer-cosmos 5056f941a9a4bd796f60fad817caffcbc2e07fef
    just setup-ref pr3136 Hrushikesh-ramilla/astronomer-cosmos 7d697d8243b7ca07d3c0c7667f79624468d8def5

# PR #3179 plus the local follow-up patch (profile/target in the dbt ls cache key)
setup-pr3179-target:
    just setup-ref pr3179-target sohailshk/astronomer-cosmos 5056f941a9a4bd796f60fad817caffcbc2e07fef
    patch -p1 -d .venv-pr3179-target/lib/python3.12/site-packages < patches/2960-profile-target-in-dbt-ls-cache-key.patch

# Cosmos with the profile/target cache-key fix (default: the fork branch at 41ad52b3).
# Pass a local checkout path or another pip spec as `src` to test something else.
# Reuses the already-provisioned .venv-main Airflow install and replaces Cosmos.
setup-fix src="astronomer-cosmos @ git+https://github.com/aoelvp94/astronomer-cosmos@41ad52b3be64ad3a4099d444ec86557d731c409a":
    #!/usr/bin/env bash
    set -euo pipefail
    if [ ! -x .venv-main/bin/python ]; then
      just setup-ref main astronomer/astronomer-cosmos 131cf3a72192987376622587538fde6e12368ba4
    fi
    rm -rf .venv-fix
    cp -a .venv-main .venv-fix
    uv pip install -q --python .venv-fix/bin/python --force-reinstall --no-deps "{{src}}"
    .venv-fix/bin/python -c "import cosmos,pathlib; print('cosmos', cosmos.__version__, pathlib.Path(cosmos.__file__).resolve())"

versions:
    @.venv/bin/python -c "import sys, airflow, cosmos; print('python', sys.version.split()[0]); print('airflow', airflow.__version__); print('cosmos', cosmos.__version__)"
    @.venv-dbt/bin/dbt --version 2>/dev/null | sed -n '1,6p'

# Generate one synthetic dbt project, e.g. `just gen 1000 /tmp/p1000`
gen n out:
    python3 scripts/gen_project.py -n {{n}} --out {{out}}

# Full matrix: sizes x variants x cold/warm, medians over `rounds`.
# For n>=5000, pass e.g. `--import-timeout 600` (Airflow's default dagbag_import_timeout is 30s).
bench sizes="100,500,1000,2500,5000" rounds="3" tag="local":
    .venv/bin/python scripts/bench.py --sizes {{sizes}} --rounds {{rounds}} --tag {{tag}}

# Quick sanity run (~1 min)
bench-smoke:
    .venv/bin/python scripts/bench.py --sizes 100 --rounds 1 --tag smoke

# #2960 dbt ls cache key repro against an installed Cosmos venv (default: .venv = 1.16.0)
repro-2960 venv=".venv" label="cosmos-1.16.0":
    REPRO_PY={{justfile_directory()}}/{{venv}}/bin/python .venv/bin/python repro/repro_2960.py --label {{label}}

# #2739 profile-cache logging repro
repro-2739 venv=".venv" label="cosmos-1.16.0":
    REPRO_PY={{justfile_directory()}}/{{venv}}/bin/python .venv/bin/python repro/repro_2739.py --label {{label}}

# End-to-end DagBag repro: switch the DAG target dev→prod on Cosmos main vs the fix
repro-target-switch:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ ! -x .venv-main/bin/python ]; then
      just setup-ref main astronomer/astronomer-cosmos 131cf3a72192987376622587538fde6e12368ba4
    fi
    if [ ! -x .venv-fix/bin/python ]; then
      just setup-fix
    fi
    .venv-main/bin/python repro/repro_target_switch.py --main-py .venv-main/bin/python --fix-py .venv-fix/bin/python

# Current Cosmos main tip used by the #2960 version follow-up (override if needed)
cosmos_main_sha := "8ad39ef2fdc62edb9a0f0353ee30ae21453895be"

# Venvs for the Cosmos-version cache-key repro: main, main with __version__ bumped, main + candidate patch
setup-repro-2960-version:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ ! -x .venv-main/bin/python ]; then
      just setup-ref main astronomer/astronomer-cosmos {{cosmos_main_sha}}
    else
      # Reinstall Cosmos at the pinned tip without recreating the whole Airflow venv.
      uv pip install -q --python .venv-main/bin/python --force-reinstall --no-deps \
        "astronomer-cosmos @ git+https://github.com/astronomer/astronomer-cosmos@{{cosmos_main_sha}}"
    fi
    rm -rf .venv-main-verbump .venv-main-verkey
    cp -a .venv-main .venv-main-verbump
    cp -a .venv-main .venv-main-verkey
    # Simulate an upgrade that does not change hashed dbt ls flags: bump only __version__.
    python3 - <<'PY'
    from pathlib import Path
    import re
    init = Path(".venv-main-verbump/lib/python3.12/site-packages/cosmos/__init__.py")
    text = init.read_text()
    text2, n = re.subn(r'^__version__ = "[^"]+"', '__version__ = "1.16.0+repro"', text, count=1, flags=re.M)
    assert n == 1, n
    init.write_text(text2)
    print("verbump", next(ln for ln in text2.splitlines() if ln.startswith("__version__")))
    PY
    patch -p1 -d .venv-main-verkey/lib/python3.12/site-packages < patches/2960-cosmos-version-in-dbt-ls-cache-key.patch
    .venv-main/bin/python -c "import cosmos; print('main', cosmos.__version__)"
    .venv-main-verbump/bin/python -c "import cosmos; print('verbump', cosmos.__version__)"
    .venv-main-verkey/bin/python -c "import cosmos; from cosmos.dbt.graph import DbtGraph; from cosmos.config import ProjectConfig; g=DbtGraph(project=ProjectConfig()); print('verkey', cosmos.__version__, [a for a in g.dbt_ls_cache_key_args if str(a).startswith('cosmos==')])"

# #2960 follow-up: Cosmos version missing from the dbt ls cache key
repro-2960-cosmos-version:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ ! -x .venv-main-verbump/bin/python ] || [ ! -x .venv-main-verkey/bin/python ]; then
      just setup-repro-2960-version
    fi
    COSMOS_MAIN_SHA={{cosmos_main_sha}} .venv-main/bin/python repro/repro_2960_cosmos_version.py \
      --main-py .venv-main/bin/python \
      --verbump-py .venv-main-verbump/bin/python \
      --patched-py .venv-main-verkey/bin/python \
      --main-sha {{cosmos_main_sha}}

# All repros on 1.16.0, main and the two open PRs (needs `just setup-prs`)
repro-all:
    just repro-2960 .venv cosmos-1.16.0
    just repro-2960 .venv-main cosmos-main
    just repro-2960 .venv-pr3179 cosmos-pr3179
    just repro-2960 .venv-pr3179-target cosmos-pr3179-plus-target
    just repro-2739 .venv cosmos-1.16.0
    just repro-2739 .venv-main cosmos-main
    just repro-2739 .venv-pr3136 cosmos-pr3136

# Optional: build a 100-model project and `astro dev parse` it (needs Docker).
# This box talks to Docker at tcp://127.0.0.1:2375; override DOCKER_HOST if needed.
astro-parse sizes="100":
    just astro-projects {{sizes}}
    cd astro && DOCKER_HOST="${DOCKER_HOST:-tcp://127.0.0.1:2375}" astro dev parse

# Synthetic projects for the Astro CLI project (astro/dags/dbt/n<N>, with a manifest)
astro-projects sizes="1000":
    for n in $(echo {{sizes}} | tr ',' ' '); do \
      python3 scripts/gen_project.py -n $n --out astro/dags/dbt/n$n > /dev/null; \
      .venv-dbt/bin/dbt parse -q --project-dir astro/dags/dbt/n$n --profiles-dir astro/dags/dbt; \
      rm -rf astro/dags/dbt/n$n/target/partial_parse.msgpack astro/dags/dbt/n$n/logs; \
    done

clean:
    rm -rf work .airflow_home_repro .airflow_home_repro_2960_version
