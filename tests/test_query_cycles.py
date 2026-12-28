"""Check the shipped scheduler against an independent FIFO ownership model."""

import json
import subprocess

from importlib.resources import files
from pathlib import Path

from hypothesis import given
from hypothesis import settings
from hypothesis import strategies as st


@settings(max_examples=32, deadline=None, derandomize=True)
@given(
    frames=st.sampled_from(["P", "B", "D", "C", "E", "PBDE", "PBEC"]),
    contenders=st.lists(
        st.tuples(st.integers(0, 4), st.booleans()), min_size=1, max_size=7
    ),
    drop_owner=st.booleans(),
    transaction=st.booleans(),
)
def test_query_ownership(
    frames: str, contenders: list[tuple[int, bool]], drop_owner: bool, transaction: bool
) -> None:
    """Keep peer frames FIFO after Sync, commit or an abandoned cycle."""
    source = files("py_pglite").joinpath("cycles.cjs").read_text()
    harness = Path(__file__).with_name("query_cycles.cjs").read_text()
    case = {
        "frames": frames,
        "contenders": contenders,
        "dropOwner": drop_owner,
        "transaction": transaction,
    }
    result = subprocess.run(
        ["node", "-e", source + "\n" + harness, json.dumps(case)],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    expected = [[0, kind] for kind in frames + "S"]
    if drop_owner:
        expected.append([0, "rollback"])
    elif transaction:
        expected.append([0, "Q"])
    arrivals = sorted(
        (at % len(frames), client)
        for client, (at, cancel) in enumerate(contenders, 1)
        if not cancel
    )
    expected.extend([client, "Q"] for _, client in arrivals)
    assert result.stdout, "a stalled queue left unresolved client promises"
    assert json.loads(result.stdout) == expected, (
        "a frame crossed the ownership boundary"
    )
