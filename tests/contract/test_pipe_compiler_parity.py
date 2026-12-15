import json
import re
from pathlib import Path
from typing import Any

import pytest

from backend.high_scale.pipe_compiler import PipeCompilerError, compile_pipe_to_clickhouse_sql, compile_pipe_to_sql

pytestmark = pytest.mark.no_postgres

_VECTORS: list[dict[str, Any]] = json.loads(
    (Path(__file__).parent / "fixtures" / "pipe_compiler_vectors.json").read_text(encoding="utf-8")
)["vectors"]


@pytest.mark.parametrize("vector", _VECTORS, ids=[v["pipe"] for v in _VECTORS])
def test_pipe_compiler_matches_the_shared_vectors(vector: dict[str, Any]) -> None:
    if vector.get("error"):
        with pytest.raises(PipeCompilerError):
            compile_pipe_to_sql(vector["pipe"])
        return
    if "literal" in vector:
        assert compile_pipe_to_clickhouse_sql(vector["pipe"]) == vector["literal"]
        return
    sql, params = compile_pipe_to_sql(vector["pipe"])
    assert re.sub(r"%\((p_\d+)\)s", r":\1", sql) == vector["sql"]
    assert params == vector["params"]
