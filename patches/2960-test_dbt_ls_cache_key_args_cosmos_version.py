"""Candidate unit test for astronomer-cosmos (tests/dbt/test_graph.py style).

Paste next to the existing `test_dbt_ls_cache_key_args_include_dbt_ls_output_args`
cases after applying `2960-cosmos-version-in-dbt-ls-cache-key.patch`. The local
repro also runs these assertions against `.venv-main-verkey`.
"""

from unittest.mock import patch

from cosmos.config import ProjectConfig
from cosmos.dbt.graph import DbtGraph


def test_dbt_ls_cache_key_args_include_cosmos_version():
    """Same config with a different Cosmos version must change the dbt ls cache key; same version stays stable."""
    with patch("cosmos.dbt.graph.__version__", "1.16.0"):
        key_a = DbtGraph(project=ProjectConfig()).dbt_ls_cache_key_args
    with patch("cosmos.dbt.graph.__version__", "1.16.0"):
        key_a2 = DbtGraph(project=ProjectConfig()).dbt_ls_cache_key_args
    with patch("cosmos.dbt.graph.__version__", "1.16.1"):
        key_b = DbtGraph(project=ProjectConfig()).dbt_ls_cache_key_args

    assert key_a == key_a2
    assert key_a != key_b
    assert "cosmos==1.16.0" in key_a
    assert "cosmos==1.16.1" in key_b
    # Version token is the only difference for an otherwise identical config.
    assert [a for a in key_a if not a.startswith("cosmos==")] == [
        b for b in key_b if not b.startswith("cosmos==")
    ]
