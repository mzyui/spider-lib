# Changelog

All notable changes to `spider-lib` are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [4.0.0] - Unreleased

First release since 3.0.4 (2026-03-27). The 4.0.0 version was prepared in
March 2026 but never published to crates.io; this release ships it.

### Breaking

- `Spider::parse` now receives a `ParseContext` instead of a raw response:
  output goes through the context (`add_item`, follow-up requests), and the
  spider itself stays immutable while parsing.
- Examples and spiders were migrated to the parse-context API.

### Added

- Send-safe selector extraction and an async parse sink in `spider-util`.
- Pagination quick-start logging documentation.
- CI workflow running format, clippy (`-D warnings`), tests, and example
  builds on every push and pull request.
- First smoke tests covering selector extraction and pipeline deduplication.

### Changed

- `spider-downloader` bumped to 1.1.0; `spider-middleware`, `spider-pipeline`,
  and `spider-util` bumped to 0.4.0.
- HTML document caches use `Rc` instead of `Arc`: the caches are
  thread-local and `Html` is neither `Send` nor `Sync`, so the atomic
  reference count bought nothing.
- Replaced the deprecated `Atomic::fetch_update` with `try_update`.

## [3.0.4] - 2026-03-27

- Built-in CSS selector API on `Response` (`response.css(...)` with
  `::text` and `::attr(...)` extraction).
- Request scheduling priority and a `request_priority` example.
- Scrapy migration guide (`MIGRATION.md`).
