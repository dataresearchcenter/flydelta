# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

flydelta is a Flight SQL proxy for Delta Lake. It allows querying Delta tables via Apache Arrow Flight with efficient streaming and predicate pushdown. The project is read-only on existing data and has no authentication logic.

## Development Commands

```bash
# Install dependencies
poetry install --with dev

# Run tests
make test
# Or directly:
poetry run pytest -v --capture=sys --cov=flydelta --cov-report=lcov

# Run a single test
poetry run pytest -v tests/test_server.py::test_server_query

# Lint
make lint

# Type checking
make typecheck

# Pre-commit hooks
poetry run pre-commit install
poetry run pre-commit run -a

# Build package
make build

# Release: cz bump (version, CHANGELOG.md, tag vX.Y.Z); pushing the tag publishes to PyPI
make bump
```

## Architecture

The codebase consists of four main modules in `flydelta/`:

- **server.py**: Flight SQL server built on PyArrow Flight. On startup, it attaches the Delta tables to one shared in-memory DuckDB database (DuckDB's `delta` extension reads the files) and creates a pool of cursors. delta-rs is only used to detect new table versions. Queries are executed via DuckDB and streamed back as Arrow record batches.

- **client.py**: Flight client for connecting to the server. Supports streaming queries (`stream_query`), full result queries (`query`), and conversion to pandas (`query_df`) and polars (`query_polars`) DataFrames.

- **cli.py**: Typer-based CLI with `serve`, `query`, and `tables` commands.

- **\_\_init\_\_.py**: Exports `Client`, `Server`, and `serve`.

## Key Design Patterns

- Connection pooling: Server maintains a pool of cursors of one shared DuckDB database, so there is one memory limit and one metadata cache
- Restricted queries: `_check_query` only allows a single `SELECT`, `_restrict_access` limits DuckDB to the table locations (not with temporary S3 credentials, DuckDB couldn't renew them). flydelta is still meant for trusted clients only
- Streaming: Results are streamed as Arrow RecordBatches with configurable batch size (default 100k rows)
- Pinned snapshots: Each table version is attached with `PIN_SNAPSHOT` under its own alias, and a view with the table's name points to the latest one. `_refresh` switches versions at most every `refresh_interval` seconds; the previous version stays attached for running queries

## Conventions

- Keep docstrings and docs short, only the essentials; the audience is developers. No reasoning essays. Inline comments only where the code would surprise otherwise. Docstrings carry Args / Returns only for public API documented in `docs/` (rendered via mkdocstrings, see `docs/reference/`); keep their `Example(s):` sections.
- No section banners (`# --- ... ---`, `// --- ... ---`) in code or tests: a comment explains surprising code, it doesn't divide a file.
- Never use em-dashes (`—`) in prose (docstrings, comments, docs, commit messages, PR text). Use a normal hyphen (`-`) or restructure the sentence.
- In `docs/` markdown prose, keep each paragraph on a single line (do not hard-wrap; one line per paragraph, separated by blank lines). Code docstrings and comments wrap normally.
- Import at module top level. Use a function-local (inline) import only to break a genuine circular dependency; a type-only import belongs under `if TYPE_CHECKING:` instead.
