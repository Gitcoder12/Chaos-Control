"""CLI integration tests for safe, atomic curation runs."""

import json

from chaos_control import main


def test_process_command_writes_jsonl_and_reports_counts(tmp_path, capsys):
    source = tmp_path / "input.jsonl"
    source.write_text(
        json.dumps({"text": "<p>Alpha record</p>", "source": "test"}) + "\n"
        + json.dumps({"text": "Alpha   record", "source": "second"}) + "\n"
        + json.dumps({"text": "   ", "source": "test"}) + "\n",
        encoding="utf-8",
    )
    output = tmp_path / "out" / "curated.jsonl"

    exit_code = main(["process", str(source), "--output", str(output)])

    assert exit_code == 0
    records = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    assert [record["status"] for record in records] == [
        "accepted",
        "duplicate",
        "quarantined",
    ]
    report = capsys.readouterr().out
    assert "Processed records: 3" in report
    assert "Duplicates: 1" in report
    assert "Quarantined: 1" in report


def test_process_command_rejects_invalid_concurrency(tmp_path, capsys):
    source = tmp_path / "input.txt"
    source.write_text("record\n", encoding="utf-8")

    exit_code = main(
        ["process", str(source), "--output", str(tmp_path / "out.jsonl"), "--max-concurrent", "0"]
    )

    assert exit_code == 2
    assert "max_concurrent" in capsys.readouterr().err


def test_failed_source_does_not_overwrite_previous_output(tmp_path, capsys):
    output = tmp_path / "curated.jsonl"
    output.write_text("previous valid output\n", encoding="utf-8")
    missing_source = tmp_path / "missing.jsonl"

    exit_code = main(["process", str(missing_source), "--output", str(output)])

    assert exit_code == 2
    assert output.read_text(encoding="utf-8") == "previous valid output\n"
    assert not list(tmp_path.glob(".curated.jsonl.*.tmp"))
    assert "failed" in capsys.readouterr().err.lower()


def test_directory_input_does_not_ingest_its_own_output(tmp_path):
    source = tmp_path / "source.txt"
    output = tmp_path / "curated.jsonl"
    source.write_text("one input record\n", encoding="utf-8")

    for _ in range(2):
        exit_code = main(["process", str(tmp_path), "--output", str(output)])
        assert exit_code == 0
        records = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
        assert len(records) == 1
        assert records[0]["text"] == "one input record"


def test_non_finite_json_values_are_quarantined_not_written(tmp_path):
    source = tmp_path / "input.jsonl"
    source.write_text(
        '{"text":"price record","source":"test","price":NaN}\n',
        encoding="utf-8",
    )
    output = tmp_path / "curated.jsonl"

    exit_code = main(["process", str(source), "--output", str(output)])

    assert exit_code == 0
    record = json.loads(output.read_text(encoding="utf-8"))
    assert record["status"] == "quarantined"
    assert "malformed_json" in record["flags"]


def test_non_string_record_text_is_quarantined(tmp_path):
    source = tmp_path / "input.jsonl"
    source.write_text(
        json.dumps({"text": {"not": "text"}, "source": "test"}) + "\n",
        encoding="utf-8",
    )
    output = tmp_path / "curated.jsonl"

    exit_code = main(["process", str(source), "--output", str(output)])

    assert exit_code == 0
    record = json.loads(output.read_text(encoding="utf-8"))
    assert record["status"] == "quarantined"
    assert "invalid_text_type" in record["flags"]


def test_cli_version_and_process_help_are_clear(capsys):
    import pytest

    with pytest.raises(SystemExit) as version_exc:
        main(["--version"])
    assert version_exc.value.code == 0
    assert "chaos-control" in capsys.readouterr().out

    with pytest.raises(SystemExit) as help_exc:
        main(["process", "--help"])
    assert help_exc.value.code == 0
    help_text = capsys.readouterr().out
    assert "Maximum concurrent source streams" in help_text
    assert "examples:" in help_text


def test_missing_file_reports_clean_reason_without_traceback(tmp_path, capsys):
    missing = tmp_path / "missing.jsonl"
    output = tmp_path / "out.jsonl"

    exit_code = main(["process", str(missing), "--output", str(output)])

    assert exit_code == 2
    stderr = capsys.readouterr().err
    assert "Input file does not exist" in stderr
    assert "Traceback" not in stderr


def test_null_and_invalid_typed_jsonl_fields_are_quarantined(tmp_path):
    source = tmp_path / "bad.jsonl"
    source.write_text(
        json.dumps({"text": "hello", "source": None}) + "\n"
        + json.dumps({"text": "hello", "source": 123}) + "\n"
        + json.dumps({"text": "hello", "source": "ok", "url": True}) + "\n"
        + "null\n",
        encoding="utf-8",
    )
    output = tmp_path / "curated.jsonl"

    exit_code = main(["process", str(source), "--output", str(output)])

    assert exit_code == 0
    records = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    assert len(records) == 4
    assert all(record["status"] == "quarantined" for record in records)
    assert records[0]["missing_fields"] == ["source"]
    assert "invalid_source_type" in records[1]["flags"]
    assert "invalid_url_type" in records[2]["flags"]
    assert "invalid_text_type" in records[3]["flags"]


def test_uppercase_http_scheme_is_detected_as_http_source():
    from chaos_control import _source_for
    from Collector import HTTPSource

    source = _source_for("HTTPS://example.test/feed.jsonl")
    assert isinstance(source, HTTPSource)


def test_directory_dedup_canonical_selection_is_deterministic(tmp_path):
    input_dir = tmp_path / "inputs"
    input_dir.mkdir()
    (input_dir / "02_second.txt").write_text("duplicate body\n", encoding="utf-8")
    (input_dir / "01_first.txt").write_text("duplicate body\n", encoding="utf-8")
    output = tmp_path / "curated.jsonl"

    exit_code = main(["process", str(input_dir), "--output", str(output)])

    assert exit_code == 0
    records = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    assert [r["source"] for r in records] == ["file:01_first.txt", "file:02_second.txt"]
    assert [r["status"] for r in records] == ["accepted", "duplicate"]
    assert records[1]["duplicate_of"] == records[0]["id"]
