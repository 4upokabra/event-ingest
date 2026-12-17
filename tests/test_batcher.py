from app.batcher import Batcher


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_full_by_size() -> None:
    batch = Batcher(max_size=3, max_wait=10, clock=FakeClock())
    for i in range(3):
        batch.add(f"{i}-0", {"n": i})
    assert batch.is_full()
    assert batch.room() == 0


def test_due_by_time_counts_from_first_item() -> None:
    clock = FakeClock()
    batch = Batcher(max_size=100, max_wait=1.0, clock=clock)
    assert not batch.is_due()  # empty batch is never due

    batch.add("1-0", {})
    clock.now = 0.6
    batch.add("2-0", {})
    assert not batch.is_due()
    assert batch.time_left() == 0.4

    clock.now = 1.0
    assert batch.is_due()


def test_same_entry_is_added_once() -> None:
    batch = Batcher(max_size=10, max_wait=1, clock=FakeClock())
    batch.add("1-0", {"a": 1})
    batch.add("1-0", {"a": 1})
    assert len(batch) == 1


def test_dedup_token_is_stable_and_clear_resets() -> None:
    batch = Batcher(max_size=10, max_wait=1, clock=FakeClock())
    batch.add("1-0", {})
    batch.add("5-0", {})
    assert batch.dedup_token() == "1-0:5-0:2"

    batch.clear()
    assert len(batch) == 0
    assert not batch.is_due()
