# Chaos-Control

[![Tests](https://github.com/Gitcoder12/Chaos-Control/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/Gitcoder12/Chaos-Control/actions/workflows/tests.yml)
[![Python](https://img.shields.io/badge/python-3.10%2B-blue)](https://www.python.org/)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache--2.0-green.svg)](LICENSE)

**A streaming-first data collection and curation pipeline for AI datasets.**

Chaos-Control collects text records from local files, directories, and HTTP(S) sources, then normalizes, deduplicates, validates, and exports them as provenance-preserving JSONL. It is designed to make dataset preparation more reproducible and auditable before data reaches an LLM training, fine-tuning, or RAG workflow.

> **Current status: v0.2.1 development MVP.** The implemented scope is intentionally smaller than the long-term vision. Chaos-Control is a data preparation tool; it does not train, fine-tune, or serve language models.

---

## What it does today

- **Multi-source ingestion** — JSONL/NDJSON, CSV, TXT, text files, directories, and optional HTTP(S) streams.
- **Streaming collection** — asynchronous source processing with bounded producer queues and configurable concurrency.
- **Text normalization** — removes non-visible HTML content and normalizes whitespace and Unicode.
- **Exact deduplication** — detects records with identical normalized text using a persistent, disk-backed SQLite index for the run.
- **Validation and quarantine** — flags empty, malformed, or structurally invalid records rather than silently treating them as good data.
- **Provenance preservation** — retains source identifiers, URLs, metadata, and raw source payloads in the output.
- **Failure integrity** — source failures abort the run; the CLI publishes output atomically only after all sources complete successfully.
- **Installable CLI** — use `chaos-control process` in scripts and local workflows.

## What it does not do yet

These are roadmap items, not current capabilities:

- Semantic or near-duplicate detection (MinHash/embeddings)
- Topic classification or LLM-assisted labeling
- Entity extraction, entity resolution, or knowledge-graph construction
- Entity-aware missing-information and conflict analysis
- Freshness/TTL tracking and automated re-crawling
- Persistent quarantine review UI
- Distributed processing, cloud storage, or verified web-scale ingestion
- Tokenization, training-example construction, model training, or model evaluation

No throughput, corpus-size, or production-readiness claim is made without reproducible benchmarks and additional reliability testing.

---

## Pipeline

```text
Local files / directories / HTTP(S)
                |
                v
        Source collection
       (async + backpressure)
                |
                v
       Record normalization
    (HTML, whitespace, Unicode)
                |
                v
        Exact deduplication
         (normalized text)
                |
                v
       Validation and flags
                |
          +-----+------+
          |            |
          v            v
       Accepted    Quarantined
          |            |
          +-----+------+
                |
                v
      Provenance-preserving JSONL
                |
                v
  Fine-tuning / RAG / dataset workflows
       (external downstream tools)
```

Duplicates are identified and retained with a duplicate status and reference to the canonical record. Quarantined records are also represented in the output with reason flags. This keeps the curation result inspectable instead of silently discarding information.

## Quick start

### Requirements

- Python 3.10 or newer
- Git
- Optional: install the `http` extra to collect HTTP(S) sources

### Install

**Windows PowerShell**

```powershell
git clone https://github.com/Gitcoder12/Chaos-Control.git
cd Chaos-Control
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

**Linux / macOS**

```bash
git clone https://github.com/Gitcoder12/Chaos-Control.git
cd Chaos-Control
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

For HTTP(S) ingestion, install the optional dependency:

```bash
pip install -e ".[http]"
```

## Run it

Create an input file named `data.jsonl`:

```jsonl
{"source":"docs-a","text":"  A useful document about machine learning.  ","url":"https://example.com/a"}
{"source":"docs-b","text":"A useful document about machine learning."}
{"source":"docs-c","text":"<p>Another document about data engineering.</p>"}
{"source":"docs-d","text":"   "}
```

Process one or more sources:

```bash
chaos-control process data.jsonl --output curated.jsonl
```

You can also process directories and multiple sources:

```bash
chaos-control process ./incoming ./more-data.jsonl --output curated.jsonl --max-concurrent 8
```

HTTP(S) JSONL example (requires the `http` extra):

```bash
chaos-control process https://example.com/dataset.jsonl --output remote-curated.jsonl
```

The command prints the number of processed, accepted, duplicate, and quarantined records. If any source fails, the run exits with an error and does not replace the previous output file with a partial dataset.

## Output

Each output line is a JSON record. The current envelope includes:

| Field | Meaning |
|---|---|
| `id` | Record identifier generated during curation |
| `text` | Normalized text |
| `source` | Source identifier |
| `url` | Source URL, when available |
| `metadata` | Additional source metadata |
| `raw` | Original source payload when available |
| `status` | `accepted`, `duplicate`, or `quarantined` |
| `duplicate_of` | Canonical record identifier for exact duplicates; otherwise null |
| `flags` | Machine-readable quality and validation flags |
| `missing_fields` | Required fields missing from the record, when applicable |

Example shape:

```json
{
  "id": "record-id",
  "text": "Normalized document text.",
  "source": "docs-a",
  "url": "https://example.com/a",
  "metadata": {},
  "raw": {"text": "  Normalized document text.  "},
  "status": "accepted",
  "duplicate_of": null,
  "flags": []
}
```

The exact identifier and metadata values are generated from the input; the example is illustrative.

## Using the data for LLM development

Chaos-Control can become an upstream component in an LLM development stack:

1. Collect and curate raw source material.
2. Audit accepted, duplicate, and quarantined records.
3. Add dataset-specific filtering, licensing, privacy, and safety review.
4. Convert approved records into the format required by the chosen training method.
5. Tokenize and train or fine-tune a model with a separate training framework.
6. Evaluate the model on held-out data and retain dataset/model provenance.

For example, a supervised fine-tuning workflow may eventually consume curated instruction/response pairs. The current MVP does **not** generate those pairs, tokenize text, select model architectures, or run training. Those should be explicit downstream stages rather than hidden assumptions inside the current curation pipeline.

## Development and tests

Install development dependencies and run:

```bash
python -m pip install -e ".[dev]"
ruff check Collector.py pipeline.py chaos_control.py tests
python -m compileall -q Collector.py pipeline.py chaos_control.py tests
pytest -q --timeout=30
chaos-control --help
```

GitHub Actions runs linting, compilation, the full test suite, and an installed-CLI smoke test on Python 3.10, 3.11, 3.12, and 3.13.

## Repository layout

```text
Chaos-Control/
├── .github/workflows/tests.yml   # CI matrix and quality checks
├── Collector.py                  # File, directory, and HTTP source collection
├── pipeline.py                   # Deterministic normalization and curation
├── chaos_control.py              # CLI and atomic JSONL publication
├── tests/
│   ├── test_cli.py
│   ├── test_collector.py
│   └── test_pipeline.py
├── pyproject.toml                # Package metadata and dependencies
├── FILE_INDEX.md                 # Tracked-file index
└── README.md
```

## Roadmap

| Milestone | Direction |
|---|---|
| **0.2.x — Reliability** | Expand adversarial input tests, failure handling, observability, and reproducible performance benchmarks |
| **0.3 — Dataset intelligence** | Configurable quality rules, language/topic labeling, semantic deduplication, entity extraction, and reviewable reports |
| **0.4 — Dataset lifecycle** | Versioned datasets, provenance manifests, freshness metadata, resumable collection, and storage adapters |
| **0.5 — LLM data integration** | Export adapters for common pretraining, supervised fine-tuning, preference, and RAG dataset formats |
| **1.0 — Stable toolkit** | Documented APIs, compatibility guarantees, security review, benchmarked limits, and release automation |

Roadmap milestones are goals, not promises that these features are already implemented.

## Design principles

1. **Streaming first** — process records incrementally and apply backpressure.
2. **Honest scope** — distinguish implemented behavior from planned capabilities.
3. **Traceable provenance** — preserve where data came from and what happened to it.
4. **No silent data loss** — surface failures and quarantine questionable records.
5. **Reproducibility** — make curation behavior testable and deterministic.
6. **Composable stages** — keep collection, curation, and downstream model workflows separable.
7. **Measurable performance** — publish capacity claims only with repeatable benchmarks.

## Related projects

Chaos-Control is intended to sit upstream of other AI infrastructure:

```text
Chaos-Control  ->  curated datasets
                         |
                         v
                 Tokenization / training
                         |
                         v
                    LLM runtime
                         |
                         v
              Evaluation and monitoring
```

It can integrate with other projects in this ecosystem, but it does not currently depend on or implement those downstream systems.

## License

Apache License 2.0. See [LICENSE](LICENSE).

## Maintainer

Dharavath Satvik — [@Gitcoder12](https://github.com/Gitcoder12)

## Engineering magazines & research journals

**Engineering and practitioner magazines**
- [ACM Queue](https://queue.acm.org/) — data systems, reliability and software engineering.
- [IEEE Spectrum](https://spectrum.ieee.org/) — computing, AI and engineering systems.
- [Communications of the ACM](https://cacm.acm.org/) — computing research and practice.

**Peer-reviewed research**
- [ACM Computing Surveys](https://dl.acm.org/journal/csur) — surveys across data management and computing.
- [IEEE Transactions on Software Engineering](https://www.computer.org/csdl/journal/ts) — software engineering and evaluation.
- [Journal of Big Data](https://journalofbigdata.springeropen.com/) — data systems, methods and applications.

**Evidence rule:** keep dataset provenance, transformations, validation failures and export lineage explicit. Collection or deduplication does not guarantee factual correctness, representativeness or training suitability.
