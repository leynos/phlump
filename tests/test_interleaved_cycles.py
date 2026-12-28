"""Generate competing command streams at the packaged queue boundary."""

import json
import subprocess

from importlib.resources import files
from pathlib import Path

from hypothesis import example
from hypothesis import given
from hypothesis import settings
from hypothesis import strategies as st


@settings(max_examples=48, deadline=None, derandomize=True)
@example(actions=[(1, "B"), (2, "B"), (1, "E"), (1, "S"), (2, "E"), (2, "S")])
@example(actions=[(2, "P"), (1, "B"), (2, "B"), (2, "X"), (1, "E"), (1, "S")])
@given(
    actions=st.lists(
        st.tuples(st.integers(1, 5), st.sampled_from(list("PBDCEQSX"))),
        min_size=1,
        max_size=60,
    )
)
def test_interleaved_sessions(actions: list[tuple[int, str]]) -> None:
    """Check each client result, including the first owner and abandoned binds."""
    source = files("py_pglite").joinpath("cycles.cjs").read_text()
    harness = Path(__file__).with_name("interleaved_cycles.cjs").read_text()
    result = subprocess.run(
        ["node", "-e", source + "\n" + harness, json.dumps(actions)],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.stdout.strip() == "drained", "one or more commands stalled"
