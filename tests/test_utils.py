import json

from utils import (
    clamp,
    ensure_parent_dir,
    generate_id,
    serialize_json,
    utc_now_iso,
    validate_json_payload,
)


def test_generate_id_pads_index_to_requested_width():
    assert generate_id("TXN", 12, width=7) == "TXN0000012"


def test_clamp_limits_value_to_range():
    assert clamp(5, 0, 10) == 5
    assert clamp(-1, 0, 10) == 0
    assert clamp(11, 0, 10) == 10


def test_validate_json_payload_accepts_json_compatible_values():
    assert validate_json_payload({"amount": 12.5, "approved": True})


def test_validate_json_payload_rejects_non_serializable_values():
    assert not validate_json_payload({"amount": object()})


def test_serialize_json_is_compact_and_deterministic():
    assert serialize_json({"b": 2, "a": 1}) == '{"a":1,"b":2}'
    assert json.loads(serialize_json({"b": 2, "a": 1})) == {"a": 1, "b": 2}


def test_ensure_parent_dir_creates_missing_directories(tmp_path):
    output = tmp_path / "nested" / "data" / "output.csv"

    ensure_parent_dir(output)

    assert output.parent.is_dir()


def test_utc_now_iso_returns_utc_z_timestamp():
    timestamp = utc_now_iso()

    assert timestamp.endswith("Z")
