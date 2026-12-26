"""
Chaos-Control — Multi-source collector.

Collects from files, directories, HTTP(S) URLs, and streams — concurrently.
Any size. Any location. Never loads everything into memory.

Usage:
    import asyncio
    from Collector import Collector, FileSource, HTTPSource

    async def main():
        collector = Collector(max_concurrent=10)
        collector.add(FileSource("data/big.jsonl"))
        collector.add(HTTPSource("https://example.com/feed.jsonl"))
        collector.add(FileSource("data/another.csv"))

        async for record in collector.stream():
            print(record.source, record.text[:60])

    asyncio.run(main())
"""

from __future__ import annotations

import asyncio
import csv
import fnmatch
import itertools
import json
import logging
import math
import os
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

DEFAULT_CHUNK_SIZE = 64 * 1024  # 64 KB
DEFAULT_MAX_CONCURRENT = 8
DEFAULT_RETRIES = 3
_CSV_BATCH_SIZE = 256
_RETRYABLE_HTTP_STATUSES = frozenset({408, 429})


# ---------------------------------------------------------------------------
# Record — unified output across every source
# ---------------------------------------------------------------------------

@dataclass
class Record:
    """One collected record. Same shape regardless of source."""

    text: str
    source: str
    url: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            **self.metadata,
            "text": self.text,
            "source": self.source,
            "url": self.url,
        }


# ---------------------------------------------------------------------------
# Source interface
# ---------------------------------------------------------------------------

class CollectionError(RuntimeError):
    """A source failed; the current collection must not publish partial output."""

    def __init__(self, source: str, detail: str | None = None) -> None:
        self.source = source
        self.detail = detail
        message = f"Collection failed for source: {source}"
        if detail:
            message = f"{message} ({detail})"
        super().__init__(message)


def _reject_json_constant(value: str) -> None:
    """Reject JavaScript-style NaN and Infinity accepted by Python's JSON parser."""
    raise ValueError(f"non-standard JSON constant: {value}")


def _strict_json_float(value: str) -> float:
    """Reject valid-looking JSON exponents that overflow to infinity."""
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError("non-finite JSON number")
    return parsed


def _strict_json_loads(value: str) -> Any:
    """Parse standards-compliant JSON and reject non-finite numeric constants."""
    return json.loads(
        value,
        parse_constant=_reject_json_constant,
        parse_float=_strict_json_float,
    )


class DataSource(ABC):
    """Base class for every source type."""

    name: str = "unknown"

    @abstractmethod
    def stream(self) -> AsyncIterator[Record]:
        """Yield records from this source."""
        ...


# ---------------------------------------------------------------------------
# File source — streams one file (JSONL / CSV / TXT)
# ---------------------------------------------------------------------------

class FileSource(DataSource):
    """Stream a single local file."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.name = f"file:{self.path.name}"

    async def stream(self) -> AsyncIterator[Record]:
        if not self.path.exists():
            raise FileNotFoundError(f"Input file does not exist: {self.path}")
        if not self.path.is_file():
            raise IsADirectoryError(f"Input path is not a file: {self.path}")

        ext = self.path.suffix.lower()
        handler = {
            ".jsonl": self._jsonl,
            ".ndjson": self._jsonl,
            ".csv": self._csv,
            ".txt": self._txt,
            ".text": self._txt,
        }.get(ext, self._txt)

        async for record in handler():
            yield record

    async def _jsonl(self) -> AsyncIterator[Record]:
        async for line in _aiter_lines(self.path):
            line = line.strip()
            if not line:
                continue
            try:
                obj = _strict_json_loads(line)
            except (json.JSONDecodeError, ValueError, RecursionError) as e:
                logger.warning("Malformed JSON in %s: %s", self.name, e)
                yield Record(
                    text="",
                    source=self.name,
                    metadata={"error": "malformed_json"},
                )
                continue

            yield _record_from_dict(obj, source=self.name)

    async def _csv(self) -> AsyncIterator[Record]:
        loop = asyncio.get_running_loop()
        with self.path.open("r", encoding="utf-8-sig", errors="replace", newline="") as f:
            reader = csv.DictReader(f)
            if not reader.fieldnames:
                return
            text_col = next(
                (
                    column
                    for column in reader.fieldnames
                    if column and column.lower() in ("text", "content", "body", "document")
                ),
                reader.fieldnames[0],
            )
            url_col = next(
                (
                    column
                    for column in reader.fieldnames
                    if column and column != text_col and column.lower() == "url"
                ),
                None,
            )
            source_col = next(
                (
                    column
                    for column in reader.fieldnames
                    if column and column != text_col and column.lower() == "source"
                ),
                None,
            )
            excluded_cols = {col for col in (text_col, url_col, source_col) if col is not None}

            def _next_batch() -> list[dict[Any, Any]]:
                return list(itertools.islice(reader, _CSV_BATCH_SIZE))

            while True:
                batch = await loop.run_in_executor(None, _next_batch)
                if not batch:
                    break
                for row in batch:
                    extra = row.pop(None, None)
                    raw_row: dict[str, Any] = {
                        str(k): v for k, v in row.items() if k is not None
                    }
                    metadata: dict[str, Any] = {
                        str(k): v
                        for k, v in row.items()
                        if k is not None and k not in excluded_cols
                    }
                    if extra is not None:
                        raw_row["extra_columns"] = extra
                        metadata["extra_columns"] = extra

                    raw_url = row.get(url_col) if url_col is not None else None
                    record_url = str(raw_url).strip() or None if raw_url else None
                    record_source = (
                        str(row.get(source_col, "") or "")
                        if source_col is not None
                        else self.name
                    )
                    yield Record(
                        text=str(row.get(text_col, "") or ""),
                        source=record_source,
                        url=record_url,
                        metadata=metadata,
                        raw=raw_row,
                    )

    async def _txt(self) -> AsyncIterator[Record]:
        async for line in _aiter_lines(self.path):
            line = line.strip()
            if line:
                yield Record(text=line, source=self.name)


# ---------------------------------------------------------------------------
# Directory source — walks a folder, streams every file
# ---------------------------------------------------------------------------

class DirectorySource(DataSource):
    """Recursively collect all files in a directory in deterministic path order."""

    def __init__(
        self,
        path: str | Path,
        pattern: str = "*",
        recursive: bool = True,
        exclude_paths: Iterable[str | Path] = (),
        ignore_dirs: Iterable[str] = (
            ".git",
            ".venv",
            "venv",
            "node_modules",
            "__pycache__",
            ".pytest_cache",
        ),
    ) -> None:
        self.path = Path(path)
        self.pattern = pattern
        self.recursive = recursive
        self.exclude_paths = {Path(item).resolve() for item in exclude_paths}
        self.ignore_dirs = frozenset(ignore_dirs)
        self.name = f"dir:{self.path.name}"

    def _iter_candidate_files(self) -> list[Path]:
        if self.recursive and "/" not in self.pattern and "\\" not in self.pattern:
            candidates: list[Path] = []
            for dirpath, dirnames, filenames in os.walk(self.path):
                dirnames[:] = sorted(d for d in dirnames if d not in self.ignore_dirs)
                base = Path(dirpath)
                for filename in sorted(filenames):
                    if fnmatch.fnmatch(filename, self.pattern):
                        candidates.append(base / filename)
            candidates.sort(key=lambda p: p.relative_to(self.path).as_posix())
            return candidates

        globber = self.path.rglob if self.recursive else self.path.glob
        matched = sorted(
            globber(self.pattern),
            key=lambda p: p.relative_to(self.path).as_posix(),
        )
        return [
            file_path
            for file_path in matched
            if not any(part in self.ignore_dirs for part in file_path.relative_to(self.path).parts)
        ]

    async def stream(self) -> AsyncIterator[Record]:
        if not self.path.exists():
            raise FileNotFoundError(f"Input directory does not exist: {self.path}")
        if not self.path.is_dir():
            raise NotADirectoryError(f"Input path is not a directory: {self.path}")

        root = self.path.resolve()
        for file_path in self._iter_candidate_files():
            relative = file_path.relative_to(self.path)
            if not file_path.is_file():
                continue
            resolved = file_path.resolve()
            try:
                resolved.relative_to(root)
            except ValueError:
                logger.warning("Skipping file symlink outside input directory: %s", relative)
                continue
            if resolved in self.exclude_paths:
                continue
            async for record in FileSource(resolved).stream():
                yield record


# ---------------------------------------------------------------------------
# HTTP source — streams remote JSONL or plain-text lines over HTTP(S)
# ---------------------------------------------------------------------------

class HTTPSource(DataSource):
    """Stream a remote HTTP(S) JSONL or text URL without downloading it all first."""

    def __init__(
        self,
        url: str,
        retries: int = DEFAULT_RETRIES,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> None:
        parsed = urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("HTTPSource requires a valid HTTP(S) URL")
        if isinstance(retries, bool) or not isinstance(retries, int) or retries < 1:
            raise ValueError("retries must be a positive integer")
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size < 1:
            raise ValueError("chunk_size must be a positive integer")
        self.url = url
        self.retries = retries
        self.chunk_size = chunk_size
        self.name = f"http:{parsed.hostname}{parsed.path}"

    async def stream(self) -> AsyncIterator[Record]:
        try:
            import httpx
        except ImportError as exc:
            raise RuntimeError(
                'HTTPSource requires the optional dependency; install with pip install -e ".[http]"'
            ) from exc

        for attempt in range(1, self.retries + 1):
            yielded_any = False
            try:
                async with (
                    httpx.AsyncClient(timeout=60.0, follow_redirects=True) as client,
                    client.stream("GET", self.url) as response,
                ):
                    response.raise_for_status()
                    async for line in _aiter_http_lines(response, self.chunk_size):
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            obj = _strict_json_loads(line)
                        except (json.JSONDecodeError, ValueError, RecursionError):
                            if line.lstrip().startswith(("{", "[")):
                                yielded_any = True
                                yield Record(
                                    text="",
                                    source=self.name,
                                    url=self.url,
                                    metadata={"error": "malformed_json"},
                                )
                            else:
                                yielded_any = True
                                yield Record(text=line, source=self.name, url=self.url)
                            continue
                        record = _record_from_dict(obj, source=self.name)
                        if record.url is None:
                            record.url = self.url
                        yielded_any = True
                        yield record
                return
            except asyncio.CancelledError:
                raise
            except httpx.HTTPError as exc:
                if yielded_any:
                    raise RuntimeError(
                        f"HTTP stream interrupted for {self.name} after yielding records: "
                        f"{type(exc).__name__}"
                    ) from exc
                if isinstance(exc, httpx.HTTPStatusError):
                    status = exc.response.status_code
                    if status < 500 and status not in _RETRYABLE_HTTP_STATUSES:
                        raise RuntimeError(
                            f"HTTP source {self.name} failed with HTTP {status}"
                        ) from exc
                logger.warning(
                    "HTTP fetch failed for %s (%d/%d): %s",
                    self.name,
                    attempt,
                    self.retries,
                    type(exc).__name__,
                )
                if attempt == self.retries:
                    raise RuntimeError(
                        f"HTTP source {self.name} failed after {self.retries} attempts: "
                        f"{type(exc).__name__}"
                    ) from exc
                await asyncio.sleep(min(2 ** attempt, 8))


# ---------------------------------------------------------------------------
# Collector — orchestrates all sources concurrently
# ---------------------------------------------------------------------------

class Collector:
    """Stream records from multiple sources at the same time."""

    def __init__(
        self,
        max_concurrent: int = DEFAULT_MAX_CONCURRENT,
        queue_size: int = 1000,
    ) -> None:
        if (
            isinstance(max_concurrent, bool)
            or not isinstance(max_concurrent, int)
            or max_concurrent < 1
        ):
            raise ValueError("max_concurrent must be a positive integer")
        if (
            isinstance(queue_size, bool)
            or not isinstance(queue_size, int)
            or queue_size < 1
        ):
            raise ValueError("queue_size must be a positive integer")
        self.sources: list[DataSource] = []
        self.max_concurrent = max_concurrent
        self.queue_size = queue_size

    def add(self, source: DataSource) -> Collector:
        """Register a source. Chainable."""
        if not callable(getattr(source, "stream", None)):
            raise TypeError("source must provide a stream() method")
        self.sources.append(source)
        return self

    def add_many(self, sources: Iterable[DataSource]) -> Collector:
        for source in sources:
            self.add(source)
        return self

    async def stream(self) -> AsyncIterator[Record]:
        """
        Stream records from all sources concurrently.

        Backpressure: if consumers are slow, producers pause.
        Failure integrity: a source error aborts the stream so callers cannot
        mistake a partial collection for a successful complete dataset.
        """
        if not self.sources:
            raise ValueError("at least one data source must be registered")

        queue: asyncio.Queue[Record | CollectionError | None] = asyncio.Queue(
            maxsize=self.queue_size
        )
        semaphore = asyncio.Semaphore(self.max_concurrent)

        async def produce(source: DataSource) -> None:
            source_name = getattr(source, "name", type(source).__name__)
            cancelled = False
            try:
                async with semaphore:
                    async for record in source.stream():
                        await queue.put(record)
            except asyncio.CancelledError:
                cancelled = True
                raise
            except Exception as exc:
                logger.debug("Source %s failed: %s", source_name, exc, exc_info=True)
                error = CollectionError(source_name, detail=str(exc))
                error.__cause__ = exc
                await queue.put(error)
            finally:
                # The sentinel is emitted after normal completion or after the
                # error event. Cancellation deliberately skips this line.
                if not cancelled:
                    await queue.put(None)

        # Start all producers
        tasks = [asyncio.create_task(produce(s)) for s in self.sources]
        finished = 0

        try:
            while finished < len(tasks):
                item = await queue.get()
                if item is None:
                    finished += 1
                    continue
                if isinstance(item, CollectionError):
                    raise item from item.__cause__
                yield item
        finally:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

async def _aiter_lines(path: Path, chunk_size: int = DEFAULT_CHUNK_SIZE) -> AsyncIterator[str]:
    """Async line iterator over a local file — streams in chunks."""
    loop = asyncio.get_running_loop()
    buffer = ""
    with path.open("r", encoding="utf-8-sig", errors="replace") as f:
        while True:
            chunk = await loop.run_in_executor(None, f.read, chunk_size)
            if not chunk:
                break
            buffer += chunk
            if "\n" in buffer:
                lines = buffer.split("\n")
                buffer = lines.pop()
                for line in lines:
                    yield line
    if buffer:
        yield buffer


async def _aiter_http_lines(response: Any, chunk_size: int) -> AsyncIterator[str]:
    """Async line iterator over an httpx streaming response."""
    buffer = b""
    first_line = True
    async for chunk in response.aiter_bytes(chunk_size=chunk_size):
        buffer += chunk
        if b"\n" in buffer:
            lines = buffer.split(b"\n")
            buffer = lines.pop()
            for raw_line in lines:
                text = raw_line.decode("utf-8", errors="replace")
                if first_line:
                    text = text.lstrip("\ufeff")
                    first_line = False
                yield text
    if buffer:
        text = buffer.decode("utf-8", errors="replace")
        if first_line:
            text = text.lstrip("\ufeff")
        yield text


def _record_from_dict(obj: Any, source: str) -> Record:
    """Convert a parsed JSON value into a Record."""
    if isinstance(obj, str):
        return Record(text=obj, source=source, raw={"value": obj})
    if not isinstance(obj, dict):
        return Record(
            text="",
            source=source,
            metadata={"error": "invalid_text_type"},
            raw={"value": obj},
        )

    text = next(
        (
            obj.get(key)
            for key in ("text", "content", "body", "document")
            if obj.get(key) is not None and obj.get(key) != ""
        ),
        "",
    )
    url = obj.get("url")
    known = {"text", "content", "body", "document", "source", "url"}
    metadata = {k: v for k, v in obj.items() if k not in known}

    if not isinstance(text, str):
        metadata["error"] = "invalid_text_type"
        text = ""

    if "source" not in obj:
        record_source: Any = source
    elif obj["source"] is None:
        record_source = ""
    else:
        record_source = obj["source"]

    record_url: Any = None if url is None or url == "" else url

    return Record(
        text=text,
        source=record_source,
        url=record_url,
        metadata=metadata,
        raw=obj,
    )


# ---------------------------------------------------------------------------
# CLI — run it standalone
# ---------------------------------------------------------------------------

def _main() -> None:
    import sys

    usage = (
        "Usage: python -m Collector <file-dir-or-url> [more...]\n"
        "For full normalization, deduplication, and atomic JSONL output, run:\n"
        "  chaos-control process <source>... --output curated.jsonl"
    )
    if len(sys.argv) < 2:
        print(usage, file=sys.stderr)
        sys.exit(1)
    if sys.argv[1] in {"-h", "--help"}:
        print(usage)
        sys.exit(0)

    logging.basicConfig(level=logging.INFO)

    async def run() -> None:
        collector = Collector(max_concurrent=8)
        for arg in sys.argv[1:]:
            if arg.lower().startswith(("http://", "https://")):
                collector.add(HTTPSource(arg))
            elif Path(arg).is_dir():
                collector.add(DirectorySource(arg))
            else:
                collector.add(FileSource(arg))

        n = 0
        async for record in collector.stream():
            n += 1
            print(f"[{n}] {record.source}: {record.text[:80]}")

        print(f"\nTotal: {n} records")

    try:
        asyncio.run(run())
    except (OSError, ValueError, TypeError, RuntimeError) as exc:
        print(f"Collector: {exc}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    _main()
