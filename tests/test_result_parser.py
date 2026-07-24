"""Tests for _result_parser."""

import json

import pytest

from dagctl._result_parser import parse_results


class TestParseResults:
    def test_valid_single_result(self):
        lines = [
            'DAGCTL_RESULT:{"task_id":"abc123","status":"succeeded","duration_ms":5200,"rows_processed":1204}',
        ]
        results = parse_results(lines)
        assert len(results) == 1
        r = results["abc123"]
        assert r.status == "succeeded"
        assert r.duration_ms == 5200
        assert r.rows_processed == 1204

    def test_valid_multiple_results_with_console_output(self):
        lines = [
            "Loading project...",
            'DAGCTL_RESULT:{"task_id":"t1","status":"succeeded","duration_ms":100}',
            "Running model_x batch 1/3...",
            'DAGCTL_RESULT:{"task_id":"t2","status":"succeeded","duration_ms":200}',
            "Done.",
            'DAGCTL_RESULT:{"task_id":"t3","status":"failed","error_message":"timeout"}',
        ]
        results = parse_results(lines)
        assert len(results) == 3
        assert results["t1"].status == "succeeded"
        assert results["t2"].status == "succeeded"
        assert results["t3"].status == "failed"
        assert results["t3"].error_message == "timeout"

    def test_truncated_json_skipped(self):
        lines = [
            'DAGCTL_RESULT:{"task_id":"abc","status":"succ',
            'DAGCTL_RESULT:{"task_id":"good","status":"succeeded","duration_ms":100}',
        ]
        results = parse_results(lines)
        assert len(results) == 1
        assert "good" in results

    def test_duplicate_task_id_last_wins(self):
        lines = [
            'DAGCTL_RESULT:{"task_id":"dup","status":"failed","error_message":"first attempt"}',
            'DAGCTL_RESULT:{"task_id":"dup","status":"succeeded","duration_ms":300}',
        ]
        results = parse_results(lines)
        assert len(results) == 1
        assert results["dup"].status == "succeeded"
        assert results["dup"].duration_ms == 300

    def test_no_prefixed_lines(self):
        lines = ["Just some console output", "More output", ""]
        results = parse_results(lines)
        assert results == {}

    def test_empty_input(self):
        results = parse_results([])
        assert results == {}

    def test_unicode_in_error_message(self):
        error = "Connection failed: ‘timeout’ — retry later ✨"
        line = json.dumps({
            "task_id": "u1",
            "status": "failed",
            "error_message": error,
        })
        results = parse_results([f"DAGCTL_RESULT:{line}"])
        assert results["u1"].error_message == error

    def test_long_error_message_truncated(self):
        long_error = "x" * 5000
        line = json.dumps({
            "task_id": "long1",
            "status": "failed",
            "error_message": long_error,
        })
        results = parse_results([f"DAGCTL_RESULT:{line}"])
        assert len(results["long1"].error_message) == 4096

    def test_whitespace_handling(self):
        lines = [
            'DAGCTL_RESULT:{"task_id":"ws","status":"succeeded","duration_ms":50}\n',
            'DAGCTL_RESULT:{"task_id":"ws2","status":"succeeded","duration_ms":60}\r\n',
        ]
        results = parse_results(lines)
        assert len(results) == 2

    def test_empty_payload_after_prefix(self):
        lines = ["DAGCTL_RESULT:"]
        results = parse_results(lines)
        assert results == {}

    def test_missing_task_id_skipped(self):
        lines = [
            'DAGCTL_RESULT:{"status":"succeeded","duration_ms":100}',
            'DAGCTL_RESULT:{"task_id":"valid","status":"succeeded","duration_ms":200}',
        ]
        results = parse_results(lines)
        assert len(results) == 1
        assert "valid" in results

    def test_malformed_json_values(self):
        line = 'DAGCTL_RESULT:{"task_id":"t1","status":"succeeded","duration_ms":"not_a_number"}'
        results = parse_results([line])
        assert results["t1"].duration_ms == "not_a_number"
