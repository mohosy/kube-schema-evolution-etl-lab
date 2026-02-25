from generator.stream import generate_stream


def test_stream_determinism_with_seed() -> None:
    left = generate_stream("r1", count=50, seed=9)
    right = generate_stream("r1", count=50, seed=9)

    for left_row, right_row in zip(left, right):
        assert left_row.schema_version == right_row.schema_version
        assert left_row.session_id == right_row.session_id
        assert left_row.subsystem == right_row.subsystem
        assert left_row.payload == right_row.payload


def test_stream_inject_breaking_change_removes_required_field() -> None:
    rows = generate_stream("r2", count=40, seed=9, inject_breaking_change=True)
    assert any("signal_mv" not in row.payload for row in rows)
