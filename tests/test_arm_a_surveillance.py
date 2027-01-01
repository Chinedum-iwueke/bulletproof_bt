from types import SimpleNamespace
from bt.institutional.arm_a_surveillance import Partition, Streams, universe
from tests.test_arm_a_coverage import example, KEY, NOW, TICK


def test_partition_reconciliation_and_gap():
    class Fake(Partition):
        def __init__(self, *args):
            super().__init__(*args)
            self.thread = SimpleNamespace(
                start=lambda: None, is_alive=lambda: True, join=lambda t: None
            )

    inventory = example(901)
    streams = Streams(None, Fake)
    streams.reconcile(inventory)
    assert (
        sum(map(lambda p: len(p.keys), streams.parts))
        == len(universe(inventory))
        == 901
    )
    assert len(streams.parts) == 12
    assert max(len(p.keys) for p in streams.parts) == 80
    streams.project(inventory)
    assert inventory.rows[KEY]["quote"] is None
    part = next(p for p in streams.parts if KEY in p.keys)
    message = dict(topic="tickers.BTCUSDT", type="snapshot", cs=4, ts=NOW, data=TICK)
    part.book.stream(message)
    streams.project(inventory)
    assert inventory.rows[KEY]["stream"] == "subscribed"
    part.book.stream(dict(message, cs=3, type="delta"))
    streams.project(inventory)
    assert inventory.rows[KEY]["quote"] is None
    inventory.rows[KEY]["status"] = "removed"
    streams.reconcile(inventory)
    assert KEY not in inventory.watch and part.stop.is_set()
    assert len(inventory.watch) == 900
    streams.close()


def test_history_asof_revision_and_gaps(tmp_path):
    from bt.institutional.arm_a_history import History

    c = example()
    c.subscribe([KEY])
    h = History(tmp_path / "observations")

    def sample(i, price):
        stamp = NOW + i * 1000
        c.clock = lambda: stamp
        c.stream(
            dict(
                topic="tickers.BTCUSDT",
                type="snapshot",
                cs=i + 1,
                ts=stamp,
                data=dict(
                    TICK,
                    bid1Price=str(price),
                    ask1Price=str(price + 1),
                    openInterest="50",
                    volume24h="500",
                ),
            )
        )
        h.record(c)
        return c.rows[KEY]["research"]["windows"]["10"]

    for i in range(10):
        assert sample(i, 100)["state"] == "incomplete"
    result = sample(10, 101)
    assert result["from_ms"] == NOW and result["change_bp"][0] == "99.5025"
    rev = c.rows[KEY]["revision"]
    assert len(h.window(KEY, rev, NOW + 5000, 10)) == 6
    assert sample(16, 102)["state"] == "gap"
    h.close()
    h = History(tmp_path / "observations")
    assert sample(17, 102)["state"] == "gap"
    c.rows[KEY]["revision"] = "a" * 64
    assert sample(18, 102)["state"] == "incomplete"
    h.close()


def test_rollover_replaces_only_complete_snapshots():
    class Fake(Partition):
        def __init__(self, *args):
            super().__init__(*args)
            self.thread = SimpleNamespace(
                start=lambda: None, is_alive=lambda: True, join=lambda t: None
            )

    c = example()
    pool = Streams(None, Fake)
    pool.reconcile(c)
    old = pool.parts[0]
    old.expires = 0
    m = dict(topic="tickers.BTCUSDT", type="snapshot", cs=4, ts=NOW, data=TICK)
    old.book.stream(m)
    pool.project(c)
    assert pool.parts == [old] and c.rows[KEY]["stream"] == "subscribed"
    new = pool.next[old]
    new.book.stream(m)
    pool.project(c)
    assert pool.parts == [new] and old.stop.is_set() and not new.stop.is_set()
    pool.close()


def test_day_of_rolling_features(tmp_path):
    from bt.institutional.arm_a_history import History, HORIZONS
    import pytest

    c = example()
    c.subscribe([KEY])
    h = History(tmp_path / "day")
    h.db.execute("PRAGMA synchronous=OFF")  # Disposable clock simulation only
    for i in range(0, 86401, 2):
        stamp = NOW + i * 1000
        c.clock = lambda: stamp
        c.last_scan["linear"] = stamp
        c.stream(
            dict(
                topic="tickers.BTCUSDT",
                type="snapshot",
                cs=i + 1,
                ts=stamp,
                data=dict(
                    TICK,
                    bid1Price="99",
                    ask1Price="101",
                    openInterest="10",
                    volume24h="100",
                ),
            )
        )
        h.record(c)
    windows = c.rows[KEY]["research"]["windows"]
    assert all(windows[str(t)]["state"] == "ok" for t in HORIZONS)
    assert windows["86400"]["from_ms"] == NOW
    assert h.db.execute("select count(*) from samples").fetchone()[0] < 1700
    h.close()
    h = History(tmp_path / "day")
    h.db.execute("PRAGMA synchronous=OFF")  # Disposable clock simulation only
    c.clock = lambda: stamp - 1
    with pytest.raises(ValueError, match="regression"):
        h.record(c)
    h.close()
