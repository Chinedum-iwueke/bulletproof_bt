from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest
from bt.institutional import arm_a_archive as arc
from bt.institutional.arm_a import coverage_receipt

from tests.test_arm_a_coverage import KEY, NOW, TICK, example

KEY_BYTES = b"x" * 32
COMMIT = "a" * 40


def frame(t):
    c = example()
    c.clock = lambda: t
    c.subscribe([KEY])
    c.stream(
        {"topic": "tickers.BTCUSDT", "type": "snapshot", "cs": 1, "ts": t, "data": TICK}
    )
    return coverage_receipt(c, COMMIT, KEY_BYTES)


@pytest.fixture
def store(monkeypatch, tmp_path):
    monkeypatch.setattr(arc, "clock", lambda: NOW + 40 * arc.DAY)
    return arc.Archive(tmp_path / "public.db", KEY_BYTES, COMMIT, floor=0)


def test_exact_concurrent_and_retention(store):
    data = frame(NOW)
    ref = store.put(data, sample=True)
    assert store.contains_sample(ref, NOW)
    with ThreadPoolExecutor(6) as pool:
        assert set(pool.map(lambda _: store.put(data, pin=True), range(6))) == {ref}
    assert store.read(ref) == data
    with closing(store.connect()) as db:
        assert db.execute("SELECT count(*) FROM raw").fetchone() == (1,)
        assert db.execute("SELECT count(*) FROM blocks").fetchone() == (arc.SHARDS,)
    assert list(store.history(0, NOW - 1)) == []
    table = next(store.history(0, NOW))
    assert table["bid"][0].as_py() == "100"
    later = store.put(frame(NOW + 60000), sample=True)
    assert len(list(store.points(KEY, NOW, NOW))) == 1
    store.acknowledge("a" * 64, NOW)
    store.collect(NOW + 2 * arc.DAY)
    with pytest.raises(FileNotFoundError):
        store.read(later)
    assert len(list(store.points(KEY, NOW, NOW + 60000))) == 2
    assert store.read(ref) == data
    store.acknowledge("a" * 64, NOW + 60001)
    store.collect(NOW + 2 * arc.DAY)
    assert not list(store.points(KEY, NOW, NOW + 60000))
    assert len(list(store.history(NOW, NOW + 60000))) == 2
    store.collect(NOW + 31 * arc.DAY)
    assert not list(store.history(0, NOW + 60000))
    assert store.read(ref) == data
    with pytest.raises(ValueError):
        store.collect(NOW)
    with pytest.raises(ValueError):
        store.collect(NOW + 50 * arc.DAY)


def test_tamper_and_scope(store):
    data = frame(NOW)
    ref = store.put(data, sample=True)
    for wrong in [data | {"signature": "a" * 64}, data | {"private": True}]:
        with pytest.raises(ValueError):
            store.put(wrong, pin=True)
    with pytest.raises(ValueError):
        store.read("../private")
    with pytest.raises(ValueError):
        arc.Archive(store.path, KEY_BYTES, "b" * 40)
    with closing(store.connect()) as db, db:
        db.execute("UPDATE blocks SET body=x'11'")
        db.execute("UPDATE minutes SET body=x'12'")
        db.execute("UPDATE raw SET body=x'13'")
    with pytest.raises(ValueError):
        list(store.points(KEY, NOW, NOW))
    with pytest.raises(ValueError):
        list(store.history(0, NOW))
    with pytest.raises(ValueError):
        store.read(ref)
    with pytest.raises(ValueError):
        arc.unpack(b"\xff" * 4)


def test_exhaustion(store):
    store.limit = 1
    assert not store.status()["ok"]


def test_clock_and_forecast(store, monkeypatch):
    monkeypatch.setattr(arc, "clock", lambda: NOW)
    store.put(frame(NOW), sample=True)
    assert store.status()["forecast"] is None
    monkeypatch.setattr(arc, "clock", lambda: NOW + 301000)
    store.put(frame(NOW + 301000), pin=True, sample=True)
    assert store.status()["forecast"] > store.status()["used"]
    with pytest.raises(ValueError):
        store.put(frame(NOW + 420000), sample=True)


def test_delta_encoding(store):
    import pyarrow as pa
    import pyarrow.parquet as pq

    store.put(frame(NOW), sample=True)
    with closing(store.connect()) as db:
        body = db.execute("SELECT body FROM minutes").fetchone()[0]
    meta = pq.ParquetFile(pa.BufferReader(body)).metadata.row_group(0)
    assert meta.column(0).compression == "ZSTD"
    assert "DELTA_BINARY_PACKED" in meta.column(0).encodings
    assert "DELTA_BYTE_ARRAY" in meta.column(2).encodings
