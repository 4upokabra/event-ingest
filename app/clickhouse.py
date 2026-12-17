"""Thin async client for the ClickHouse HTTP interface.

A driver is not needed here: inserts go as JSONEachRow in the request body,
and selects use server-side query parameters ({name:Type}), so user input is
never glued into SQL.
"""

from collections.abc import Mapping, Sequence
from typing import Any, Self

import httpx
import orjson

from app.config import Settings


class ClickHouseError(Exception):
    """ClickHouse answered, but with an error (bad data, bad query)."""


class ClickHouseUnavailable(Exception):
    """ClickHouse could not be reached: connection refused, timeout, 5xx from a proxy."""


class ClickHouse:
    def __init__(
        self,
        url: str,
        user: str,
        password: str,
        database: str,
        timeout: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._database = database
        self._client = httpx.AsyncClient(
            base_url=url,
            timeout=timeout,
            headers={"X-ClickHouse-User": user, "X-ClickHouse-Key": password},
            transport=transport,
        )

    @classmethod
    def from_settings(cls, s: Settings) -> Self:
        return cls(
            s.clickhouse_url,
            s.clickhouse_user,
            s.clickhouse_password,
            s.clickhouse_database,
            s.clickhouse_timeout_seconds,
        )

    async def _post(self, params: dict[str, str], content: bytes) -> httpx.Response:
        try:
            response = await self._client.post("/", params=params, content=content)
        except httpx.TransportError as exc:
            raise ClickHouseUnavailable(str(exc)) from exc
        if response.status_code in (502, 503, 504):
            raise ClickHouseUnavailable(f"HTTP {response.status_code}")
        if response.status_code != 200:
            raise ClickHouseError(response.text[:500])
        return response

    async def execute(self, sql: str) -> None:
        await self._post({"database": self._database}, sql.encode())

    async def insert_rows(
        self,
        table: str,
        rows: Sequence[Mapping[str, Any]],
        dedup_token: str | None = None,
    ) -> None:
        params = {
            "database": self._database,
            "query": f"INSERT INTO {table} FORMAT JSONEachRow",
            "date_time_input_format": "best_effort",
            "deduplicate_blocks_in_dependent_materialized_views": "1",
        }
        if dedup_token:
            # Retrying the same batch with the same token is a no-op in ClickHouse.
            params["insert_deduplication_token"] = dedup_token
        body = b"\n".join(orjson.dumps(row) for row in rows)
        await self._post(params, body)

    async def select(
        self, sql: str, params: Mapping[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        query_params = {"database": self._database}
        for name, value in (params or {}).items():
            query_params[f"param_{name}"] = str(value)
        response = await self._post(query_params, f"{sql} FORMAT JSONEachRow".encode())
        return [orjson.loads(line) for line in response.content.splitlines() if line]

    async def ping(self) -> bool:
        try:
            response = await self._client.get("/ping")
        except httpx.TransportError:
            return False
        return response.status_code == 200

    async def aclose(self) -> None:
        await self._client.aclose()
