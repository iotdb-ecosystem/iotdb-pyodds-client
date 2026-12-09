from __future__ import annotations

import base64
import json
from collections.abc import Mapping

import pytest

from iotdb_pyodds import Batch, IoTDBBatchStore, IoTDBRestClient, IoTDBRestError, Model, TableColumn


class FakeTransport:
    def __init__(self, *responses: tuple[int, object]) -> None:
        self.responses = list(responses)
        self.calls: list[tuple[str, Mapping[str, str], dict[str, object], float]] = []

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> tuple[int, bytes]:
        self.calls.append((url, dict(headers), json.loads(body.decode("utf-8")), timeout))
        status, response = self.responses.pop(0)
        return status, json.dumps(response).encode("utf-8")


def client(
    transport: FakeTransport,
    *,
    model: Model | str = Model.TREE,
    api_version: int | None = None,
    database: str | None = None,
    **options: object,
) -> IoTDBRestClient:
    default_api_version = 1 if model == Model.TABLE or (isinstance(model, str) and model.lower() == "table") else 2
    return IoTDBRestClient(
        "http://iotdb.example:18080/",
        "reader",
        "secret",
        model=model,
        api_version=api_version if api_version is not None else default_api_version,
        database=database,
        transport=transport,
        **options,
    )


def test_tree_v2_native_columnar_response_maps_rows_and_authentication() -> None:
    transport = FakeTransport((200, {
        "code": 200,
        "expressions": ["root.site.sensor.temperature", "root.site.sensor.active"],
        "columnNames": [],
        "dataTypeList": ["FLOAT", "BOOLEAN"],
        "timestamps": [1000, 2000],
        "values": [["21.5", "22.0"], ["true", "false"]],
    }))
    result = client(transport).query("SELECT * FROM root.site.sensor")

    url, headers, payload, timeout = transport.calls[0]
    assert url == "http://iotdb.example:18080/rest/v2/query"
    assert headers["Authorization"] == "Basic " + base64.b64encode(b"reader:secret").decode("ascii")
    assert payload == {"sql": "SELECT * FROM root.site.sensor", "row_limit": 10_000}
    assert timeout == 30.0
    assert result.columns == ("Time", "root.site.sensor.temperature", "root.site.sensor.active")
    assert result.rows == ((1000, 21.5, True), (2000, 22.0, False))


def test_tree_v1_routes_and_transposes_tablet_data() -> None:
    transport = FakeTransport((200, {"code": 200}))
    db = client(transport, api_version=1)
    db.insert_tablet("root.site.sensor", [10, 20], ["temperature", "count"], ["FLOAT", "INT32"], [[1.5, 2], [3.5, 4]])

    url, _, payload, _ = transport.calls[0]
    assert url == "http://iotdb.example:18080/rest/v1/insertTablet"
    assert payload == {
        "deviceId": "root.site.sensor",
        "timestamps": [10, 20],
        "measurements": ["temperature", "count"],
        "dataTypes": ["FLOAT", "INT32"],
        "values": [[1.5, 3.5], [2, 4]],
        "isAligned": False,
    }


def test_table_query_uses_database_and_maps_row_results() -> None:
    transport = FakeTransport((200, {
        "code": 200,
        "column_names": ["time", "temperature"],
        "column_types": ["TIMESTAMP", "FLOAT"],
        "values": [[1000, "18.75"], [2000, "19.25"]],
    }))
    result = client(transport, model="table", database="telemetry").query("SELECT time, temperature FROM readings")

    url, _, payload, _ = transport.calls[0]
    assert url == "http://iotdb.example:18080/rest/table/v1/query"
    assert payload["database"] == "telemetry"
    assert result.columns == ("time", "temperature")
    assert result.rows == ((1000, 18.75), (2000, 19.25))
    assert result.records() == [
        {"time": 1000, "temperature": 18.75},
        {"time": 2000, "temperature": 19.25},
    ]


def test_table_create_database_has_no_selected_database_and_builds_schema() -> None:
    transport = FakeTransport((200, {"code": 200}), (200, {"code": 200}))
    db = client(transport, model="table", database="telemetry")
    db.create_database("analytics")
    db.create_table("readings", [
        TableColumn("site", "STRING", "TAG"),
        TableColumn("temperature", "FLOAT", "FIELD"),
    ])

    create_db = transport.calls[0][2]
    assert create_db == {"sql": "CREATE DATABASE IF NOT EXISTS analytics", "database": ""}
    assert transport.calls[1][2] == {
        "sql": "CREATE TABLE IF NOT EXISTS readings (site STRING TAG, temperature FLOAT FIELD)",
        "database": "telemetry",
    }


def test_table_tablet_uses_row_values_and_checks_categories() -> None:
    transport = FakeTransport((200, {"code": 200}))
    db = client(transport, model=Model.TABLE, database="telemetry")
    db.insert_tablet(
        "readings", [500], ["site", "temperature"], ["STRING", "FLOAT"], [["north", 18.75]],
        categories=["TAG", "FIELD"],
    )
    payload = transport.calls[0][2]
    assert transport.calls[0][0].endswith("/rest/table/v1/insertTablet")
    assert payload["values"] == [["north", 18.75]]
    assert payload["column_categories"] == ["TAG", "FIELD"]
    with pytest.raises(ValueError, match="valid category"):
        db.insert_tablet("readings", [600], ["temperature"], ["FLOAT"], [[20.0]], categories=["TIME"])
    assert len(transport.calls) == 1


def test_pagination_validates_and_appends_numeric_bounds() -> None:
    transport = FakeTransport((200, {"code": 200, "column_names": ["time"], "values": []}))
    db = client(transport, model="table", database="telemetry")
    db.query_page("SELECT time FROM readings;", 25, 75)
    assert transport.calls[0][2]["sql"] == "SELECT time FROM readings LIMIT 25 OFFSET 75"
    with pytest.raises(ValueError, match="already contains"):
        db.query_page("SELECT time FROM readings LIMIT 10", 5, 0)
    with pytest.raises(ValueError, match="positive integer"):
        db.query_page("SELECT time FROM readings", True, 0)


def test_create_tree_schema_uses_validated_paths_and_types() -> None:
    transport = FakeTransport((200, {"code": 200}), (200, {"code": 200}))
    db = client(transport, model=Model.TREE)
    db.create_database("root.site")
    db.create_tree_timeseries("root.site.sensor.temperature", "FLOAT")
    assert transport.calls[0][2]["sql"] == "CREATE DATABASE IF NOT EXISTS root.site"
    assert transport.calls[1][2]["sql"] == (
        "CREATE TIMESERIES root.site.sensor.temperature WITH DATATYPE=FLOAT, ENCODING=PLAIN"
    )
    with pytest.raises(ValueError, match="measurement path"):
        db.create_tree_timeseries("root.site.sensor", "FLOAT")
    with pytest.raises(ValueError, match="unsupported"):
        db.create_tree_timeseries("root.site.sensor.status", "FLOAT; DROP DATABASE x")


def test_invalid_configuration_and_closed_connection_fail_fast() -> None:
    with pytest.raises(ValueError, match=r"HTTP\(S\)"):
        IoTDBRestClient("http://user@host", "u", "p")
    with pytest.raises(ValueError, match="supports API"):
        IoTDBRestClient("http://host", "u", "p", model="table", api_version=2)
    with pytest.raises(ValueError, match="simple unquoted"):
        IoTDBRestClient("http://host", "u", "p", database="demo;DROP")
    db = IoTDBRestClient("http://host", "u", "p")
    db.close()
    with pytest.raises(IoTDBRestError, match="closed"):
        db.query("SELECT * FROM root.site.sensor")


def test_server_and_transport_errors_preserve_status_codes() -> None:
    server = FakeTransport((200, {"code": 507, "message": "storage full"}))
    error = None
    with pytest.raises(IoTDBRestError, match="storage full") as captured:
        client(server).query("SELECT * FROM root.site.sensor")
    error = captured.value
    assert error.status_code == 200
    assert error.server_code == 507

    http = FakeTransport((503, {"message": "unavailable"}))
    with pytest.raises(IoTDBRestError, match="unavailable") as captured:
        client(http).execute_sql("CREATE DATABASE root.site")
    assert captured.value.status_code == 503


def test_model_store_exposes_read_and_batch_write_workflow() -> None:
    transport = FakeTransport(
        (200, {"code": 200, "column_names": ["time", "temperature"], "data_types": ["TIMESTAMP", "FLOAT"], "values": [[1000, 18.75]]}),
        (200, {"code": 200}),
    )
    db = client(transport)
    store = IoTDBBatchStore(db)
    assert store.read("SELECT time, temperature FROM root.site.sensor") == [
        {"time": 1000, "temperature": 18.75},
    ]
    store.write(Batch("root.site.sensor", [2000], ["temperature"], ["FLOAT"], [[19.5]]))
    assert transport.calls[1][0].endswith("/rest/v2/insertTablet")


def test_result_decoder_handles_response_shape_without_column_names() -> None:
    result = IoTDBRestClient.decode_result({
        "column_names": [],
        "expressions": ["root.site.sensor.temperature"],
        "data_types": ["FLOAT"],
        "timestamps": [4000],
        "values": [["21.0"]],
    })
    assert result.columns == ("Time", "root.site.sensor.temperature")
    assert result.rows == ((4000, 21.0),)
