"""Apply app/sql/*.sql to ClickHouse. Run as `python -m app.migrate`."""

import asyncio
import logging
from importlib import resources

from app.clickhouse import ClickHouse, ClickHouseUnavailable
from app.config import Settings, get_settings

log = logging.getLogger("migrate")


def load_statements(database: str) -> list[str]:
    statements: list[str] = []
    files = sorted(
        (f for f in resources.files("app.sql").iterdir() if f.name.endswith(".sql")),
        key=lambda f: f.name,
    )
    for file in files:
        text = file.read_text(encoding="utf-8").replace("{db}", database)
        lines = [line for line in text.splitlines() if not line.strip().startswith("--")]
        statements += [s.strip() for s in "\n".join(lines).split(";") if s.strip()]
    return statements


async def migrate(settings: Settings, attempts: int = 30) -> None:
    # Connect to "default": the target database may not exist yet.
    ch = ClickHouse(
        settings.clickhouse_url,
        settings.clickhouse_user,
        settings.clickhouse_password,
        "default",
        settings.clickhouse_timeout_seconds,
    )
    try:
        for attempt in range(1, attempts + 1):
            if await ch.ping():
                break
            log.info("waiting for ClickHouse (%d/%d)", attempt, attempts)
            await asyncio.sleep(1)
        else:
            raise ClickHouseUnavailable("ClickHouse did not come up")
        for statement in load_statements(settings.clickhouse_database):
            await ch.execute(statement)
        log.info("migrations applied")
    finally:
        await ch.aclose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    asyncio.run(migrate(get_settings()))
