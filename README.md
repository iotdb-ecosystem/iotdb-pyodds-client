# Python REST Client and Batch Store

A small dependency-free Python client and model-facing batch adapter for Apache IoTDB.

## Features

- Tree model REST v1/v2 SQL calls and tablet writes.
- Table model REST v1 queries, schema creation, pagination, and tablet writes.
- Basic authentication, request timeout, TLS verification, response size limits, and structured errors.
- Result mapping for Tree columnar responses and Table row responses, including numeric and boolean conversion.
- A minimal `IoTDBBatchStore` read/page/write interface for batch or model workflows.
- Injectable HTTP transport for deterministic tests.

## Requirements

- Python 3.10+
- `pytest` for tests

## Install and test

```sh
python -m pip install -e ".[test]"
python -m pytest
```

The library uses only the Python standard library at runtime.

## Example

```python
from iotdb_pyodds import Batch, IoTDBBatchStore, IoTDBRestClient, Model

client = IoTDBRestClient(
    "http://localhost:18080",
    "root",
    "root",
    model=Model.TABLE,
    database="telemetry",
)
store = IoTDBBatchStore(client)

page = store.read_page("SELECT time, temperature FROM readings", limit=100, offset=0)
store.write(Batch(
    target="readings",
    timestamps=[1700000000000],
    columns=["temperature"],
    data_types=["FLOAT"],
    values=[[21.5]],
    categories=["FIELD"],
), database="telemetry")
```

Tree writes accept root-qualified device paths. Table writes require a database, simple table and column identifiers, and one `TAG`, `ATTRIBUTE`, or `FIELD` category per column. This library provides a reusable client/adapter; it does not patch or integrate into another ML project.

## Provenance

This project is the Apache IoTDB counterpart of [`Shawshank-Smile/PYTSDA-TDengine`](https://github.com/Shawshank-Smile/PYTSDA-TDengine), a TDengine platform component integration. Upstream is licensed under MIT; any upstream code adapted for IoTDB remains under that license. Attribution is recorded in [NOTICE](NOTICE).
