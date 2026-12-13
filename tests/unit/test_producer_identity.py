"""Unit tests for stable replay-record identity used in dead-letter deduplication."""

from iot_pipeline.producer import compute_replay_record_id


def test_same_file_and_line_index_produces_identical_id():
    id_first_replay = compute_replay_record_id("abc123def4567890", 42)
    id_second_replay = compute_replay_record_id("abc123def4567890", 42)
    assert id_first_replay == id_second_replay


def test_distinct_identical_lines_do_not_collapse():
    id_line_5 = compute_replay_record_id("abc123def4567890", 5)
    id_line_12 = compute_replay_record_id("abc123def4567890", 12)
    assert id_line_5 != id_line_12


def test_different_file_digests_do_not_collide():
    id_file_a = compute_replay_record_id("aaaa1111bbbb2222", 0)
    id_file_b = compute_replay_record_id("cccc3333dddd4444", 0)
    assert id_file_a != id_file_b
