import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any


@dataclass
class Batcher:
    """Collects stream entries until there are max_size of them or the
    oldest one has waited max_wait seconds, whichever comes first.

    Items stay in the batch until clear() is called after a successful insert:
    if ClickHouse is down, the same batch is retried, with the same dedup token.
    """

    max_size: int
    max_wait: float
    clock: Callable[[], float] = time.monotonic
    _ids: list[str] = field(default_factory=list)
    _rows: list[dict[str, Any]] = field(default_factory=list)
    _seen: set[str] = field(default_factory=set)
    _first_at: float | None = None

    def add(self, entry_id: str, row: dict[str, Any]) -> None:
        if entry_id in self._seen:  # the same entry may be reclaimed twice
            return
        if not self._ids:
            self._first_at = self.clock()
        self._ids.append(entry_id)
        self._rows.append(row)
        self._seen.add(entry_id)

    def __len__(self) -> int:
        return len(self._ids)

    @property
    def ids(self) -> list[str]:
        return list(self._ids)

    @property
    def rows(self) -> list[dict[str, Any]]:
        return list(self._rows)

    def room(self) -> int:
        return max(0, self.max_size - len(self._ids))

    def is_full(self) -> bool:
        return len(self._ids) >= self.max_size

    def is_due(self) -> bool:
        return self._first_at is not None and self.clock() - self._first_at >= self.max_wait

    def time_left(self) -> float:
        if self._first_at is None:
            return self.max_wait
        return max(0.0, self.max_wait - (self.clock() - self._first_at))

    def dedup_token(self) -> str:
        # Stream IDs are unique and ordered, so first/last/count identify the batch.
        return f"{self._ids[0]}:{self._ids[-1]}:{len(self._ids)}"

    def clear(self) -> None:
        self._ids.clear()
        self._rows.clear()
        self._seen.clear()
        self._first_at = None
