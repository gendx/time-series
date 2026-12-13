# time-series - Easily collect and archive open data over time

[![Minimum Rust 1.95.0](https://img.shields.io/badge/rust-1.95.0%2B-orange.svg?logo=rust)](https://releases.rs/docs/1.95.0/)
[![Lines of Code](https://www.aschey.tech/tokei/github/gendx/time-series?category=code&branch=main)](https://github.com/gendx/time-series)
[![Dependencies](https://deps.rs/repo/github/gendx/time-series/status.svg?path=archiver)](https://deps.rs/repo/github/gendx/time-series?path=archiver)
[![Build Status](https://github.com/gendx/time-series/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/gendx/time-series/actions/workflows/build.yml)
[![Test Status](https://github.com/gendx/time-series/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/gendx/time-series/actions/workflows/tests.yml)

This project facilitates archiving of open data with a simple configuration
format. Data is fetched at regular intervals and collected into a database,
leveraging interning with the [`jinterner` crate](https://docs.rs/jinterner) to
deduplicate data that didn't change.

## Archiver configuration

The `config.json` file expects a list of data sources. The following example
fetches a JSON data source every minute, passing an API access key in a custom
HTTP header, and accumulating a database at `data/my-data.db`. Every week or
whenever the in-memory database exceeds 100 MiB (whichever happens first), the
database file is rotated: the current database is optimized and compressed to
`data/my-data.db.br`, and the running database file is reset.

```json
{"sources": [
    {
        "title": "My data source title",
        "url": "https://example.com/my/data.json",
        "format": "json",
        "frequency": {"minutes": 1},
        "reference": "https://example.com/explanation/page.html",
        "license": "https://example.com/some/license/page.html",
        "http_headers": [
            ["api-key", "super_secret_access_key"]
        ],
        "target": {
            "directory": "data",
            "filename": "my-data.db"
        },
        "rotate": {
            "memory_limit": {"mib": 100},
            "frequency": {"weeks": 1}
        }
    }
]}
```
