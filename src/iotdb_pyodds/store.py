from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence

from .client import IoTDBRestClient, Model, QueryResult


@dataclass(frozen=True)
class Batch:
    target: str
    timestamps: Sequence[int]
    columns: Sequence[str]
    data_types: Sequence[str]
    values: Sequence[Sequence[Any]]
    categories: Sequence[str] | None = None


class IoTDBBatchStore:
    """Small model-facing adapter for query and batch persistence workflows."""

    def __init__(self, client: IoTDBRestClient) -> None:
        self.client = client

    def read(self, sql: str, database: str | None = None) -> list[dict[str, Any]]:
        return self.client.query(sql, database).records()

    def read_page(
        self,
        sql: str,
        limit: int,
        offset: int,
        database: str | None = None,
    ) -> QueryResult:
        return self.client.query_page(sql, limit, offset, database)

    def write(self, batch: Batch, database: str | None = None) -> dict[str, Any]:
        return self.client.insert_tablet(
            device_or_table=batch.target,
            timestamps=batch.timestamps,
            columns=batch.columns,
            data_types=batch.data_types,
            values=batch.values,
            database=database,
            categories=batch.categories if self.client.model is Model.TABLE else None,
        )
