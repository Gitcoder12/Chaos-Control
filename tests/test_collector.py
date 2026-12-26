"""Tests for collector parsing, directory safety, and failure propagation."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from Collector import CollectionError, Collector, DirectorySource, FileSource


class CollectorTests(unittest.TestCase):
    def test_jsonl_file_source_normalizes_records(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "records.jsonl"
            path.write_text(
                json.dumps({"text": "first", "source": "unit"}) + "\n"
                + json.dumps({"content": "second", "tag": "demo"}) + "\n",
                encoding="utf-8",
            )

            async def collect():
                return [record async for record in FileSource(path).stream()]

            records = asyncio.run(collect())

            self.assertEqual([record.text for record in records], ["first", "second"])
            self.assertEqual(records[0].source, "unit")
            self.assertEqual(records[1].metadata["tag"], "demo")

    def test_csv_file_source_selects_text_column(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "records.csv"
            path.write_text("id,content,url\n1,alpha,https://example.com/a\n", encoding="utf-8")

            async def collect():
                return [record async for record in FileSource(path).stream()]

            records = asyncio.run(collect())

            self.assertEqual(len(records), 1)
            self.assertEqual(records[0].text, "alpha")
            self.assertEqual(records[0].url, "https://example.com/a")
            self.assertEqual(records[0].metadata["id"], "1")

    def test_directory_source_recursively_collects_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "one.txt").write_text("first\n", encoding="utf-8")
            nested = root / "nested"
            nested.mkdir()
            (nested / "two.txt").write_text("second\n", encoding="utf-8")

            async def collect():
                return [record async for record in DirectorySource(root).stream()]

            records = asyncio.run(collect())

            self.assertEqual(sorted(record.text for record in records), ["first", "second"])

    def test_directory_source_ignores_repository_and_virtualenv_directories(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "real.txt").write_text("keep\n", encoding="utf-8")
            for name in (".git", ".venv", "node_modules", "__pycache__"):
                ignored = root / name
                ignored.mkdir()
                (ignored / "hidden.txt").write_text("ignore\n", encoding="utf-8")

            async def collect():
                return [record async for record in DirectorySource(root).stream()]

            records = asyncio.run(collect())
            self.assertEqual([record.text for record in records], ["keep"])

    def test_directory_source_excludes_output_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.txt"
            output = root / "curated.jsonl"
            temporary = root / ".curated.jsonl.tmp"
            source.write_text("source record\n", encoding="utf-8")
            output.write_text("old output\n", encoding="utf-8")
            temporary.write_text("temporary output\n", encoding="utf-8")

            async def collect():
                return [
                    record async for record in DirectorySource(
                        root, exclude_paths=[output, temporary]
                    ).stream()
                ]

            records = asyncio.run(collect())
            self.assertEqual([record.text for record in records], ["source record"])

    def test_missing_file_fails_instead_of_silently_returning_zero_records(self):
        with tempfile.TemporaryDirectory() as directory:
            missing = Path(directory) / "missing.jsonl"

            async def collect():
                return [record async for record in FileSource(missing).stream()]

            with self.assertRaises(FileNotFoundError):
                asyncio.run(collect())

    def test_collector_propagates_source_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            collector = Collector(max_concurrent=2)
            collector.add(FileSource(Path(directory) / "missing.txt"))

            async def collect():
                return [record async for record in collector.stream()]

            with self.assertRaises(CollectionError):
                asyncio.run(collect())

    def test_collector_validates_resource_limits(self):
        with self.assertRaises(ValueError):
            Collector(max_concurrent=0)
        with self.assertRaises(ValueError):
            Collector(queue_size=0)
        with self.assertRaises(ValueError):
            Collector(max_concurrent=True)

    def test_collector_requires_at_least_one_source(self):
        async def collect():
            return [record async for record in Collector().stream()]

        with self.assertRaises(ValueError):
            asyncio.run(collect())


    def test_collector_single_source_completes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "one.txt"
            path.write_text("single source\n", encoding="utf-8")

            async def collect():
                collector = Collector().add(FileSource(path))
                return [record async for record in collector.stream()]

            records = asyncio.run(collect())
            self.assertEqual([record.text for record in records], ["single source"])

    def test_collector_rejects_invalid_source_objects(self):
        collector = Collector()
        with self.assertRaises(TypeError):
            collector.add("not-a-source")  # type: ignore[arg-type]

    def test_collector_error_preserves_underlying_cause_and_detail(self):
        with tempfile.TemporaryDirectory() as directory:
            missing = Path(directory) / "missing.txt"
            collector = Collector(max_concurrent=1).add(FileSource(missing))

            async def collect():
                return [record async for record in collector.stream()]

            with self.assertRaises(CollectionError) as ctx:
                asyncio.run(collect())

            self.assertIn("Input file does not exist", str(ctx.exception))
            self.assertIsInstance(ctx.exception.__cause__, FileNotFoundError)

    def test_utf8_bom_files_are_parsed_cleanly(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            jsonl_path = root / "bom.jsonl"
            jsonl_path.write_bytes(
                b"\xef\xbb\xbf" + json.dumps({"text": "bom jsonl", "source": "s"}).encode("utf-8")
            )
            csv_path = root / "bom.csv"
            csv_path.write_bytes(b"\xef\xbb\xbftext,Source,URL\nhello csv,csv-src,https://ex.test\n")

            async def collect():
                jsonl_records = [r async for r in FileSource(jsonl_path).stream()]
                csv_records = [r async for r in FileSource(csv_path).stream()]
                return jsonl_records, csv_records

            jsonl_records, csv_records = asyncio.run(collect())

            self.assertEqual(jsonl_records[0].text, "bom jsonl")
            self.assertEqual(jsonl_records[0].metadata, {})
            self.assertEqual(csv_records[0].text, "hello csv")
            self.assertEqual(csv_records[0].source, "csv-src")
            self.assertEqual(csv_records[0].url, "https://ex.test")
            self.assertEqual(csv_records[0].metadata, {})

    def test_csv_extra_columns_do_not_create_none_keys(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "wide.csv"
            path.write_text("id,text\n1,hello,overflow1,overflow2\n", encoding="utf-8")

            async def collect():
                return [record async for record in FileSource(path).stream()]

            records = asyncio.run(collect())

            self.assertEqual(len(records), 1)
            self.assertNotIn(None, records[0].metadata)
            self.assertNotIn(None, records[0].raw)
            self.assertEqual(records[0].metadata["extra_columns"], ["overflow1", "overflow2"])

    def test_directory_source_yields_files_in_deterministic_order(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "z.txt").write_text("last\n", encoding="utf-8")
            (root / "a.txt").write_text("first\n", encoding="utf-8")
            sub = root / "b_dir"
            sub.mkdir()
            (sub / "m.txt").write_text("middle\n", encoding="utf-8")

            async def collect():
                return [record.text async for record in DirectorySource(root).stream()]

            self.assertEqual(asyncio.run(collect()), ["first", "middle", "last"])

    def test_record_to_dict_does_not_allow_metadata_to_overwrite_core_fields(self):
        from Collector import Record

        record = Record(
            text="real text",
            source="real-source",
            url="https://example.test",
            metadata={
                "text": "forged",
                "source": "forged",
                "url": "https://evil.test",
                "tag": "ok",
            },
        )
        as_dict = record.to_dict()
        self.assertEqual(as_dict["text"], "real text")
        self.assertEqual(as_dict["source"], "real-source")
        self.assertEqual(as_dict["url"], "https://example.test")
        self.assertEqual(as_dict["tag"], "ok")

    def test_record_from_dict_does_not_fabricate_none_string_for_null_values(self):
        from Collector import _record_from_dict

        null_source = _record_from_dict({"text": "hello", "source": None}, source="file:a.jsonl")
        self.assertEqual(null_source.source, "")

        null_line = _record_from_dict(None, source="file:a.jsonl")
        self.assertEqual(null_line.text, "")
        self.assertEqual(null_line.metadata.get("error"), "invalid_text_type")

        list_line = _record_from_dict(["a", "b"], source="file:a.jsonl")
        self.assertEqual(list_line.metadata.get("error"), "invalid_text_type")

        string_line = _record_from_dict("plain json string", source="file:a.jsonl")
        self.assertEqual(string_line.text, "plain json string")

        bad_types = _record_from_dict({"text": "ok", "source": 42, "url": True}, source="fallback")
        self.assertEqual(bad_types.source, 42)
        self.assertIs(bad_types.url, True)


class StrictJsonParsingTests(unittest.TestCase):
    def test_rejects_numeric_exponents_that_overflow_to_infinity(self):
        from Collector import _strict_json_loads

        for value in ("1e999", "-1e999"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                _strict_json_loads(value)

    def test_accepts_finite_exponent_values(self):
        from Collector import _strict_json_loads

        self.assertEqual(_strict_json_loads("1.25e2"), 125.0)


try:
    import httpx as _httpx
except ImportError:  # pragma: no cover - optional extra
    _httpx = None


@unittest.skipIf(_httpx is None, "httpx optional extra not installed")
class HTTPSourceTests(unittest.TestCase):
    def _patch_client(self, handler):
        import unittest.mock

        assert _httpx is not None
        transport = _httpx.MockTransport(handler)
        real_async_client = _httpx.AsyncClient

        def fake_async_client(*args, **kwargs):
            kwargs["transport"] = transport
            return real_async_client(*args, **kwargs)

        return unittest.mock.patch("httpx.AsyncClient", side_effect=fake_async_client)

    def test_http_source_follows_redirects_and_strips_bom(self):
        from Collector import HTTPSource

        assert _httpx is not None
        seen_urls: list[str] = []

        def handler(request):
            seen_urls.append(str(request.url))
            if str(request.url) == "https://example.test/start":
                return _httpx.Response(302, headers={"Location": "https://example.test/final"})
            body = b'\xef\xbb\xbf{"text":"redirected","source":"remote"}\nplain line\n'
            return _httpx.Response(200, content=body)

        async def collect():
            with self._patch_client(handler):
                return [r async for r in HTTPSource("https://example.test/start").stream()]

        records = asyncio.run(collect())
        self.assertEqual(seen_urls, ["https://example.test/start", "https://example.test/final"])
        self.assertEqual([r.text for r in records], ["redirected", "plain line"])
        self.assertEqual(records[0].source, "remote")

    def test_http_source_does_not_retry_404_client_errors(self):
        from Collector import HTTPSource

        assert _httpx is not None
        calls = 0

        def handler(request):
            nonlocal calls
            calls += 1
            return _httpx.Response(404)

        async def collect():
            with self._patch_client(handler):
                return [
                    r async for r in HTTPSource("https://example.test/missing", retries=3).stream()
                ]

        with self.assertRaises(RuntimeError) as ctx:
            asyncio.run(collect())

        self.assertEqual(calls, 1)
        self.assertIn("404", str(ctx.exception))

    def test_http_source_retries_transient_503_before_yielding(self):
        import unittest.mock

        from Collector import HTTPSource

        assert _httpx is not None
        calls = 0

        def handler(request):
            nonlocal calls
            calls += 1
            if calls == 1:
                return _httpx.Response(503)
            return _httpx.Response(200, content=b'{"text":"recovered","source":"remote"}\n')

        async def noop_sleep(_delay: float) -> None:
            return None

        async def collect():
            with (
                self._patch_client(handler),
                unittest.mock.patch("Collector.asyncio.sleep", side_effect=noop_sleep),
            ):
                return [
                    r async for r in HTTPSource("https://example.test/flaky", retries=3).stream()
                ]

        records = asyncio.run(collect())
        self.assertEqual(calls, 2)
        self.assertEqual([r.text for r in records], ["recovered"])

    def test_http_source_does_not_replay_after_mid_stream_disconnect(self):
        from Collector import HTTPSource

        assert _httpx is not None
        calls = 0
        seen: list[str] = []

        class BrokenStream(_httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'{"text":"first","source":"remote"}\n{"text":"second","source":"remote"}\n'
                raise _httpx.ReadError("connection reset")

        def handler(request):
            nonlocal calls
            calls += 1
            return _httpx.Response(200, stream=BrokenStream())

        async def collect():
            with self._patch_client(handler):
                async for record in HTTPSource(
                    "https://example.test/feed", retries=3, chunk_size=16
                ).stream():
                    seen.append(record.text)

        with self.assertRaises(RuntimeError) as ctx:
            asyncio.run(collect())

        self.assertEqual(seen, ["first"])
        self.assertEqual(calls, 1)
        self.assertIn("interrupted", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
