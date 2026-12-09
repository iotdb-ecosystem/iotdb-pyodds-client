from __future__ import annotations

import base64
import json
import re
import ssl
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Iterable, Mapping, Sequence
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


Transport = Callable[[str, Mapping[str, str], bytes, float], tuple[int, bytes | str]]


class Model(str, Enum):
    TREE = "tree"
    TABLE = "table"


@dataclass(frozen=True)
class QueryResult:
    columns: tuple[str, ...]
    data_types: tuple[str, ...]
    rows: tuple[tuple[Any, ...], ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "columns", tuple(self.columns))
        object.__setattr__(self, "data_types", tuple(self.data_types))
        object.__setattr__(self, "rows", tuple(tuple(row) for row in self.rows))

    def records(self) -> list[dict[str, Any]]:
        return [dict(zip(self.columns, row)) for row in self.rows]


@dataclass(frozen=True)
class TableColumn:
    name: str
    data_type: str
    category: str = "FIELD"


class IoTDBRestError(RuntimeError):
    def __init__(self, message: str, status_code: int | None = None, server_code: Any = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.server_code = server_code


class IoTDBRestClient:
    _identifier = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
    _tree_path = re.compile(r"^root(?:\.[A-Za-z_][A-Za-z0-9_]*)+$")
    _data_types = {
        "BOOLEAN", "INT32", "INT64", "FLOAT", "DOUBLE", "TEXT", "STRING",
        "TIMESTAMP", "DATE", "BLOB",
    }
    _categories = {"TAG", "ATTRIBUTE", "FIELD"}
    _query_keywords = {"SELECT", "SHOW", "LIST", "DESCRIBE", "DESC", "EXPLAIN"}
    _comment_prefix = re.compile(r"\A(?:\s|--[^\n]*(?:\n|$)|/\*.*?\*/)+", re.DOTALL)

    def __init__(
        self,
        endpoint: str,
        username: str,
        password: str,
        model: Model | str = Model.TREE,
        api_version: int = 2,
        database: str | None = None,
        timeout: float = 30.0,
        row_limit: int = 10_000,
        verify_tls: bool = True,
        max_response_bytes: int = 16 * 1024 * 1024,
        transport: Transport | None = None,
    ) -> None:
        parts = urlsplit(endpoint)
        if (
            parts.scheme not in ("http", "https")
            or not parts.hostname
            or parts.username is not None
            or parts.password is not None
            or parts.query
            or parts.fragment
        ):
            raise ValueError("endpoint must be an HTTP(S) URL without credentials, query, or fragment")
        if not isinstance(username, str) or not username or not isinstance(password, str):
            raise ValueError("username and password must be strings")
        try:
            selected_model = Model(model.lower()) if isinstance(model, str) else Model(model)
        except (TypeError, ValueError) as error:
            raise ValueError("model must be 'tree' or 'table'") from error
        if api_version not in (1, 2):
            raise ValueError("api_version must be 1 or 2")
        if selected_model is Model.TABLE and api_version != 1:
            raise ValueError("Table REST supports API version 1 only")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError("timeout must be a positive number")
        if isinstance(row_limit, bool) or not isinstance(row_limit, int) or not 1 <= row_limit <= 1_000_000:
            raise ValueError("row_limit must be between 1 and 1000000")
        if isinstance(max_response_bytes, bool) or not isinstance(max_response_bytes, int) or max_response_bytes < 1024:
            raise ValueError("max_response_bytes must be at least 1024")
        if transport is not None and not callable(transport):
            raise ValueError("transport must be callable")
        normalized_endpoint = endpoint.rstrip("/")
        if not normalized_endpoint:
            raise ValueError("endpoint is required")

        self.endpoint = normalized_endpoint
        self.username = username
        self.password = password
        self.model = selected_model
        self.api_version = api_version
        self.database = self._validate_database(database) if database is not None else None
        self.timeout = float(timeout)
        self.row_limit = row_limit
        self.verify_tls = bool(verify_tls)
        self.max_response_bytes = max_response_bytes
        self.transport = transport
        self.closed = False

    def execute_sql(self, sql: str, database: str | None = None) -> dict[str, Any]:
        self._ensure_open()
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("sql must be a non-empty string")
        query = self._is_query(sql)
        payload: dict[str, Any] = {"sql": sql}
        if query:
            payload["rowLimit" if self.model is Model.TREE and self.api_version == 1 else "row_limit"] = self.row_limit
        if self.model is Model.TABLE:
            if self._is_create_database(sql):
                payload["database"] = ""
            else:
                selected_database = self.database if database is None else self._validate_database(database)
                if query and not selected_database:
                    raise ValueError("database is required for Table queries")
                payload["database"] = selected_database or ""
        operation = "query" if query else "nonQuery"
        return self._post(self._route(operation), payload)

    def query(self, sql: str, database: str | None = None) -> QueryResult:
        if not self._is_query(sql):
            raise ValueError("a read query is required")
        return self.decode_result(self.execute_sql(sql, database))

    def query_page(self, sql: str, limit: int, offset: int, database: str | None = None) -> QueryResult:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be a positive integer")
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError("offset must be a non-negative integer")
        if self._first_keyword(sql) != "SELECT":
            raise ValueError("pagination only supports SELECT queries")
        if re.search(r"\b(?:LIMIT|OFFSET)\b", sql, re.IGNORECASE):
            raise ValueError("query already contains LIMIT or OFFSET")
        normalized_sql = sql.strip().rstrip(";").rstrip()
        return self.query(f"{normalized_sql} LIMIT {limit} OFFSET {offset}", database)

    def create_database(self, database: str) -> dict[str, Any]:
        name = self._validate_database(database)
        target = name if self.model is Model.TREE else name
        return self.execute_sql(f"CREATE DATABASE IF NOT EXISTS {target}", database="" if self.model is Model.TABLE else None)

    def create_tree_timeseries(self, path: str, data_type: str) -> dict[str, Any]:
        self._require_tree()
        if not isinstance(path, str) or not self._tree_path.fullmatch(path) or len(path.split(".")) < 4:
            raise ValueError("path must be a root-qualified measurement path")
        normalized_type = self._validate_type(data_type)
        return self.execute_sql(f"CREATE TIMESERIES {path} WITH DATATYPE={normalized_type}, ENCODING=PLAIN")

    def create_table(self, table: str, columns: Sequence[TableColumn], database: str | None = None) -> dict[str, Any]:
        self._require_table()
        table_name = self._validate_identifier(table, "table")
        if not columns:
            raise ValueError("at least one Table column is required")
        definitions = []
        for column in columns:
            name = self._validate_identifier(column.name, "column")
            data_type = self._validate_type(column.data_type)
            category = str(column.category).upper()
            if category not in self._categories:
                raise ValueError("category must be TAG, ATTRIBUTE, or FIELD")
            definitions.append(f"{name} {data_type} {category}")
        return self.execute_sql(
            f"CREATE TABLE IF NOT EXISTS {table_name} ({', '.join(definitions)})",
            database=database,
        )

    def insert_tablet(
        self,
        device_or_table: str,
        timestamps: Sequence[int],
        columns: Sequence[str],
        data_types: Sequence[str],
        values: Sequence[Sequence[Any]],
        database: str | None = None,
        categories: Sequence[str] | None = None,
        is_aligned: bool = False,
    ) -> dict[str, Any]:
        self._ensure_open()
        if len(timestamps) != len(values):
            raise ValueError("values and timestamps must have the same row count")
        if not columns or len(data_types) != len(columns):
            raise ValueError("data_types must match a non-empty columns sequence")
        names = [self._validate_identifier(column, "column") for column in columns]
        kinds = [self._validate_type(kind) for kind in data_types]
        normalized_rows = []
        for timestamp, row in zip(timestamps, values):
            if isinstance(timestamp, bool) or not isinstance(timestamp, int):
                raise ValueError("timestamps must be integer values")
            if len(row) != len(columns):
                raise ValueError("every values row must match the column count")
            normalized_rows.append(list(row))

        if self.model is Model.TABLE:
            selected_database = self.database if database is None else self._validate_database(database)
            table_name = self._validate_identifier(device_or_table, "table")
            if not selected_database:
                raise ValueError("Table REST requires a database for tablet writes")
            normalized_categories = [str(category).upper() for category in categories or ()]
            if len(normalized_categories) != len(columns) or any(
                category not in self._categories for category in normalized_categories
            ):
                raise ValueError("Table REST requires one valid category per column")
            payload = {
                "table": table_name,
                "timestamps": list(timestamps),
                "column_names": names,
                "column_categories": normalized_categories,
                "data_types": kinds,
                "values": normalized_rows,
                "database": selected_database,
            }
            path = "/rest/table/v1/insertTablet"
        else:
            if not isinstance(device_or_table, str) or not self._tree_path.fullmatch(device_or_table):
                raise ValueError("Tree device must be a root-qualified path")
            if self.api_version == 1:
                payload = {
                    "deviceId": device_or_table,
                    "timestamps": list(timestamps),
                    "measurements": names,
                    "dataTypes": kinds,
                    "values": [list(column) for column in zip(*normalized_rows)],
                    "isAligned": bool(is_aligned),
                }
                path = "/rest/v1/insertTablet"
            else:
                payload = {
                    "device": device_or_table,
                    "timestamps": list(timestamps),
                    "measurements": names,
                    "data_types": kinds,
                    "values": [list(column) for column in zip(*normalized_rows)],
                    "is_aligned": bool(is_aligned),
                }
                path = "/rest/v2/insertTablet"
        return self._post(path, payload)

    def list_databases(self) -> QueryResult:
        return self.query("SHOW DATABASES")

    def list_tables(self, database: str | None = None) -> QueryResult:
        self._require_table()
        return self.query("SHOW TABLES", database)

    def close(self) -> None:
        self.closed = True

    def _route(self, operation: str) -> str:
        if self.model is Model.TABLE:
            return f"/rest/table/v1/{operation}"
        return f"/rest/v{self.api_version}/{operation}"

    def _post(self, path: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        token = base64.b64encode(f"{self.username}:{self.password}".encode("utf-8")).decode("ascii")
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json; charset=utf-8",
            "Authorization": f"Basic {token}",
        }
        url = self.endpoint + path
        try:
            if self.transport is not None:
                status, response_body = self.transport(url, headers, body, self.timeout)
            else:
                request = Request(url, data=body, headers=headers, method="POST")
                context = None if self.verify_tls else ssl._create_unverified_context()
                try:
                    with urlopen(request, timeout=self.timeout, context=context) as response:
                        status = response.getcode()
                        response_body = response.read(self.max_response_bytes + 1)
                except HTTPError as error:
                    status = error.code
                    response_body = error.read(self.max_response_bytes + 1)
        except IoTDBRestError:
            raise
        except URLError as error:
            raise IoTDBRestError(f"REST connection failed: {error.reason}") from error
        except Exception as error:
            raise IoTDBRestError(f"REST request failed: {error}") from error

        if isinstance(response_body, str):
            response_body = response_body.encode("utf-8")
        if not isinstance(response_body, bytes):
            raise IoTDBRestError("transport returned an invalid response body", status)
        if len(response_body) > self.max_response_bytes:
            raise IoTDBRestError("response exceeds the configured size limit", status)
        try:
            decoded = json.loads(response_body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as error:
            raise IoTDBRestError(f"server returned invalid JSON: {error}", status) from error
        if not isinstance(decoded, dict):
            raise IoTDBRestError("server returned a non-object JSON response", status)
        server_code = decoded.get("code")
        if status < 200 or status >= 300:
            raise IoTDBRestError(str(self._message(decoded, f"HTTP {status}")), status, server_code)
        if server_code is not None and str(server_code) not in ("200", "0"):
            raise IoTDBRestError(str(self._message(decoded, "Statement failed")), status, server_code)
        return decoded

    @classmethod
    def decode_result(cls, response: Mapping[str, Any]) -> QueryResult:
        data = response.get("data") if isinstance(response.get("data"), Mapping) else response
        columns = cls._first_nonempty(data, "column_names", "columnNames", "expressions", "columns")
        data_types = cls._first_nonempty(data, "data_types", "dataTypes", "dataTypeList", "column_types", "columnTypes")
        timestamps = data.get("timestamps") or []
        values = cls._first_nonempty(data, "values", "rows")
        columns = [str(value) for value in columns]
        data_types = [str(value) for value in data_types]
        rows: list[list[Any]] = []

        native_dataset = isinstance(data.get("expressions"), list) and isinstance(data.get("values"), list)
        if native_dataset:
            row_count = len(timestamps) if timestamps else (len(values[0]) if values else 0)
            for index in range(row_count):
                row: list[Any] = []
                if timestamps:
                    row.append(timestamps[index])
                for column_index, column in enumerate(values):
                    row.append(column[index] if index < len(column) else None)
                rows.append(row)
            if timestamps and (not columns or columns[0].lower() not in ("time", "timestamp")):
                columns.insert(0, "Time")
                data_types.insert(0, "TIMESTAMP")
        else:
            for raw_row in values:
                if isinstance(raw_row, Mapping):
                    rows.append([raw_row.get(column) for column in columns])
                elif isinstance(raw_row, (list, tuple)):
                    rows.append(list(raw_row))
                else:
                    raise IoTDBRestError("server returned an invalid result row")
            if timestamps and len(timestamps) == len(rows) and (
                not columns or columns[0].lower() not in ("time", "timestamp")
            ):
                columns.insert(0, "Time")
                data_types.insert(0, "TIMESTAMP")
                for row, timestamp in zip(rows, timestamps):
                    row.insert(0, timestamp)

        while len(data_types) < len(columns):
            data_types.append("")
        converted_rows = []
        for row in rows:
            normalized = [
                cls._convert(value, data_types[index] if index < len(data_types) else "")
                for index, value in enumerate(row[: len(columns)])
            ]
            normalized.extend([None] * (len(columns) - len(normalized)))
            converted_rows.append(tuple(normalized))
        return QueryResult(tuple(columns), tuple(data_types[: len(columns)]), tuple(converted_rows))

    @staticmethod
    def _first_nonempty(data: Mapping[str, Any], *keys: str) -> list[Any]:
        empty: list[Any] | None = None
        for key in keys:
            value = data.get(key)
            if isinstance(value, list):
                if value:
                    return value
                empty = value
        return empty or []

    @staticmethod
    def _convert(value: Any, data_type: str) -> Any:
        if value is None:
            return None
        kind = data_type.upper()
        try:
            if kind in {"INT32", "INT64", "INTEGER", "BIGINT"}:
                return int(value)
            if kind in {"FLOAT", "DOUBLE"}:
                return float(value)
            if kind in {"BOOLEAN", "BOOL"} and isinstance(value, str):
                lowered = value.lower()
                if lowered not in {"true", "false"}:
                    raise ValueError("invalid boolean value")
                return lowered == "true"
        except (TypeError, ValueError) as error:
            raise IoTDBRestError(f"invalid {kind} query value: {value!r}") from error
        if kind not in {"TEXT", "STRING"} and isinstance(value, str) and value.lower() == "null":
            return None
        return value

    @classmethod
    def _validate_identifier(cls, value: str, label: str) -> str:
        if not isinstance(value, str) or not cls._identifier.fullmatch(value):
            raise ValueError(f"{label} must be a simple unquoted identifier")
        return value

    def _validate_database(self, value: str) -> str:
        if not isinstance(value, str) or not value:
            raise ValueError("database is required")
        if self.model is Model.TREE:
            if not self._tree_path.fullmatch(value) or len(value.split(".")) < 2:
                raise ValueError("Tree database must be a root-qualified path with simple unquoted identifiers")
            return value
        return self._validate_identifier(value, "database")

    @classmethod
    def _validate_type(cls, value: str) -> str:
        normalized = str(value).upper()
        if normalized not in cls._data_types:
            raise ValueError("unsupported data type")
        return normalized

    @classmethod
    def _first_keyword(cls, sql: str) -> str:
        if not isinstance(sql, str):
            return ""
        text = cls._comment_prefix.sub("", sql)
        match = re.match(r"([A-Za-z]+)", text)
        return match.group(1).upper() if match else ""

    @classmethod
    def _is_query(cls, sql: str) -> bool:
        return cls._first_keyword(sql) in cls._query_keywords

    @classmethod
    def _is_create_database(cls, sql: str) -> bool:
        return bool(re.match(r"^CREATE\s+DATABASE\b", cls._comment_prefix.sub("", sql), re.IGNORECASE))

    @staticmethod
    def _message(response: Mapping[str, Any], fallback: str) -> Any:
        return response.get("message") or response.get("error") or response.get("status") or fallback

    def _require_tree(self) -> None:
        if self.model is not Model.TREE:
            raise ValueError("operation requires the Tree model")

    def _require_table(self) -> None:
        if self.model is not Model.TABLE:
            raise ValueError("operation requires the Table model")

    def _ensure_open(self) -> None:
        if self.closed:
            raise IoTDBRestError("connection is closed")
