import asyncio
import gzip
import json
from pathlib import Path
import signal
import sys

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import recorder as recorder_module
from recorder import (
    BookSequence, Recorder, Spool, Storage, compress_pending, configured_series,
    message_kind, recording_root, run_recorders,
)


@pytest.fixture(autouse=True)
def disable_real_storage(monkeypatch):
    monkeypatch.delenv("SUPABASE_URL", raising=False)
    monkeypatch.delenv("SUPABASE_SERVICE_ROLE_KEY", raising=False)


def test_book_snapshot_delta_duplicate_and_gap():
    sequence = BookSequence()
    assert sequence.accept({"U": 100, "u": 100}) == "snapshot"
    assert sequence.accept({"U": 101, "u": 103}) == "delta"
    assert sequence.accept({"U": 101, "u": 103}) == "duplicate"
    with pytest.raises(ValueError, match="gap"):
        sequence.accept({"U": 105, "u": 105})
    assert sequence.last == 103
    assert BookSequence().accept({"U": 200, "u": 200}) == "snapshot"


def test_crash_recovery_preserves_complete_records(tmp_path):
    (tmp_path / "crashed.open").write_bytes(b'{"good":1}\n{"incomplete":')
    spool = Spool(tmp_path)
    assert spool.recovered == 1
    assert spool.truncated_bytes == len(b'{"incomplete":')
    path = compress_pending(tmp_path / "crashed.pending")
    assert gzip.decompress(path.read_bytes()) == b'{"good":1}\n'


def test_spool_keeps_exchange_precision_and_timestamps(tmp_path):
    spool = Spool(tmp_path)
    spool.write("depthUpdate", {"E": 1789967605997838588, "p": "0.0100"}, book_update_type="snapshot")
    spool.seal()
    path = compress_pending(next(tmp_path.glob("*.pending")))
    row = json.loads(gzip.decompress(path.read_bytes()))
    assert row["payload"]["E"] == 1789967605997838588
    assert row["payload"]["p"] == "0.0100"
    assert isinstance(row["received_at_ns"], int)
    assert row["book_update_type"] == "snapshot"


def test_failed_upload_keeps_local_recording(tmp_path, monkeypatch):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "test-secret")
    path = tmp_path / "20260921T000000-test.jsonl.gz"
    path.write_bytes(gzip.compress(b'{}\n'))

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(503))) as client:
            with pytest.raises(httpx.HTTPStatusError):
                await Storage().upload(client, path)
        assert path.exists()
    asyncio.run(run())


@pytest.mark.parametrize("same", [True, False])
def test_duplicate_upload_verified_before_deleting(tmp_path, monkeypatch, same):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "test-secret")
    path = tmp_path / "20260921T000000-test.jsonl.gz"
    data = gzip.compress(b'{}\n')
    path.write_bytes(data)
    def serve(request):
        if request.method == "POST":
            return httpx.Response(409, json={"error": "Duplicate"})
        return httpx.Response(200, content=data if same else b"different")
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            if same:
                await Storage().upload(client, path)
                assert not path.exists()
            else:
                with pytest.raises(RuntimeError, match="checksum"):
                    await Storage().upload(client, path)
                assert path.exists()
    asyncio.run(run())


def test_trade_ticker_reference_classification():
    assert message_kind({"E": 1, "s": "x", "t": 123, "p": "0.5", "q": "10", "m": True}) == "trade"
    assert message_kind({"E": 1, "s": "x", "b": "0.5", "B": "10"}) == "bookTicker"
    assert message_kind({"e": "thirdPartyPrice", "E": 1789967604}) == "thirdPartyPrice"


def test_failed_worker_terminates_for_restart(tmp_path, monkeypatch):
    async def broken(self):
        raise RuntimeError("worker failed")
    monkeypatch.setattr(Recorder, "metadata_loop", broken)
    async def run():
        recorder = Recorder(tmp_path)
        with pytest.raises(RuntimeError, match="worker failed"):
            await asyncio.wait_for(recorder.run(), 3)
        assert recorder.stop.is_set()
        assert list((tmp_path / "spool").glob("*.pending"))
    asyncio.run(run())


def test_default_and_explicit_horizon_configuration(monkeypatch, tmp_path):
    monkeypatch.delenv("CONTRACT_SERIES", raising=False)
    assert configured_series() == ("BTC05M",)
    monkeypatch.setenv("CONTRACT_SERIES", " BTC05M, btc15m ")
    assert configured_series() == ("BTC05M", "BTC15M")
    assert configured_series("BTC15M") == ("BTC15M",)
    assert recording_root(tmp_path, "BTC05M") == tmp_path
    assert recording_root(tmp_path, "BTC15M") == tmp_path / "btc15m"


@pytest.mark.parametrize("value", ["", ",", "BTC05M,", "BTC5M", "ETH15M", "BTC05M,BTC05M", "BTC15M,btc15m"])
def test_invalid_configuration_fails_before_recording(value, tmp_path):
    with pytest.raises(ValueError):
        configured_series(value)
    with pytest.raises(ValueError):
        Recorder(tmp_path / "invalid", series="ETH15M")
    assert not (tmp_path / "invalid").exists()


def sample_event(series):
    ticker = series + "6001010015"
    return {
        "ticker": ticker, "series": series, "status": "active",
        "expiryDate": "2060-01-01T00:15:00Z",
        "sourceDetails": {"agency": "lukka", "index": "LS-LRRR-XBTUSD"},
        "contracts": [{
            "instrumentSymbol": "GEMI-" + ticker + "-UP",
            "effectiveDate": "2020-01-01T00:00:00Z",
            "expiryDate": "2060-01-01T00:15:00Z",
        }],
    }


@pytest.mark.parametrize("series,other", [("BTC05M", "BTC15M"), ("BTC15M", "BTC05M")])
def test_discovery_filters_horizon_and_uses_metadata_reference(tmp_path, monkeypatch, series, other):
    subscriptions = {}

    async def fake_stream(self, key, wanted):
        subscriptions[key] = wanted
        await self.stop.wait()

    monkeypatch.setattr(Recorder, "stream", fake_stream)
    own_event, other_event = sample_event(series), sample_event(other)
    requests = []

    def serve(request):
        requests.append(request)
        offset = int(request.url.params["offset"])
        page = [other_event] if offset == 0 else [own_event]
        return httpx.Response(200, json={"data": page, "pagination": {"total": 2}})

    async def run():
        collector = Recorder(tmp_path, series)
        try:
            async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
                await collector.discover(client)
            await asyncio.sleep(0)
            symbol = own_event["contracts"][0]["instrumentSymbol"]
            assert set(collector.streams) == {symbol.lower(), "lukka:LS-LRRR-XBTUSD@indexPrice", "contractStatus"}
            assert subscriptions[symbol.lower()] == [symbol + suffix for suffix in ("@depth@100ms", "@bookTicker", "@trade")]
            assert collector.db.execute("SELECT ticker FROM events").fetchall() == [(own_event["ticker"],)]
            assert collector.spool.counts["event_metadata"] == 1
            assert collector.last_discovery is not None
            assert len(requests) == 2
        finally:
            collector.stop.set()
            await asyncio.gather(*collector.streams.values())
            collector.spool.seal()
            collector.db.close()
    asyncio.run(run())


@pytest.mark.parametrize("series,other,prefix", [("BTC05M", "BTC15M", "btc5m"), ("BTC15M", "BTC05M", "btc15m")])
def test_metadata_status_and_catalog_are_isolated(tmp_path, series, other, prefix):
    collector = Recorder(recording_root(tmp_path, series), series)
    try:
        own_event = sample_event(series)
        other_event = sample_event(other)
        collector.save_event(other_event, "test")
        collector.save_event({**own_event, "series": other}, "test")
        collector.save_event(own_event, "test")
        collector.save_event({**own_event, "status": "settled"}, "test")
        assert collector.db.execute("SELECT ticker, terminal FROM events").fetchall() == [(own_event["ticker"], 1)]
        assert collector.settled == 1
        assert collector.spool.counts["event_metadata"] == 2
        own_symbol = own_event["contracts"][0]["instrumentSymbol"]
        assert collector.accepts_contract_status({"s": own_symbol.lower()})
        assert not collector.accepts_contract_status({"s": other_event["contracts"][0]["instrumentSymbol"]})
        assert not collector.accepts_contract_status({"s": "WRONG-" + own_symbol})
        assert not collector.accepts_contract_status({})
        status = collector.status()
        assert status["series"] == series
        assert status["archive_prefix"] == prefix
        assert status["version"] == "1.1.0"
    finally:
        collector.spool.seal()
        collector.db.close()


def test_upload_prefixes_are_isolated_and_five_minute_path_unchanged(tmp_path, monkeypatch):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "test-secret")
    monkeypatch.setenv("SUPABASE_BUCKET", "gemini-btc5m-raw")
    paths = []

    def serve(request):
        assert request.method == "POST"
        assert request.headers["x-upsert"] == "false"
        paths.append(request.url.path)
        return httpx.Response(200, json={})

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            for series in ("BTC05M", "BTC15M"):
                directory = recording_root(tmp_path, series)
                directory.mkdir(parents=True, exist_ok=True)
                path = directory / "20261012T000000-test.jsonl.gz"
                path.write_bytes(gzip.compress(b'{}\n'))
                await Storage(series).upload(client, path)
                assert not path.exists()
    asyncio.run(run())
    assert paths == [
        "/storage/v1/object/gemini-btc5m-raw/btc5m/2026-10-12/20261012T000000-test.jsonl.gz",
        "/storage/v1/object/gemini-btc5m-raw/btc15m/2026-10-12/20261012T000000-test.jsonl.gz",
    ]


def read_spool(directory):
    return [json.loads(line) for path in (directory / "spool").glob("*.pending")
            for line in path.read_text().splitlines()]


@pytest.mark.parametrize("failed_series", ["BTC05M", "BTC15M"])
def test_one_horizon_failure_stops_both_and_preserves_spools(tmp_path, monkeypatch, failed_series):
    async def wait_for_shutdown(self):
        await self.stop.wait()

    async def broken(self):
        if self.series == failed_series:
            await asyncio.sleep(0)
            raise RuntimeError("horizon worker failed")
        await self.stop.wait()

    monkeypatch.setattr(Recorder, "metadata_loop", broken)
    monkeypatch.setattr(Recorder, "upload_loop", wait_for_shutdown)
    monkeypatch.setattr(Recorder, "health_loop", wait_for_shutdown)

    async def run():
        collectors = [Recorder(recording_root(tmp_path, series), series) for series in ("BTC05M", "BTC15M")]
        with pytest.raises(RuntimeError, match="horizon worker failed"):
            await asyncio.wait_for(run_recorders(collectors), 3)
        for collector in collectors:
            assert collector.stop.is_set()
            rows = read_spool(collector.root)
            assert rows[0]["kind"] == "collector_start"
            assert rows[0]["payload"]["series"] == collector.series
            assert rows[-1]["kind"] == "collector_stop"
            assert not list(collector.spool.root.glob("*.open"))
            assert json.loads((collector.root / "status.json").read_text())["series"] == collector.series
    asyncio.run(run())


def test_escaped_stream_failure_is_fatal(tmp_path, monkeypatch):
    async def fake_metadata(self):
        async def failed_stream():
            raise RuntimeError("stream worker failed")
        task = asyncio.create_task(failed_stream())
        self.streams["test"] = task
        task.add_done_callback(self.stream_finished)
        await self.stop.wait()

    async def wait_for_shutdown(self):
        await self.stop.wait()

    monkeypatch.setattr(Recorder, "metadata_loop", fake_metadata)
    monkeypatch.setattr(Recorder, "upload_loop", wait_for_shutdown)
    monkeypatch.setattr(Recorder, "health_loop", wait_for_shutdown)

    async def run():
        collector = Recorder(tmp_path)
        with pytest.raises(RuntimeError, match="stream worker failed"):
            await asyncio.wait_for(collector.run(), 3)
        assert collector.stop.is_set()
    asyncio.run(run())


def test_main_shared_signal_stops_both_and_releases_locks(tmp_path, monkeypatch):
    import fcntl
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("CONTRACT_SERIES", "BTC05M,BTC15M")
    started = []
    handlers = {}

    async def fake_metadata(self):
        started.append(self.series)
        if len(started) == 2:
            handlers[signal.SIGTERM]()
        await self.stop.wait()

    async def wait_for_shutdown(self):
        await self.stop.wait()

    monkeypatch.setattr(Recorder, "metadata_loop", fake_metadata)
    monkeypatch.setattr(Recorder, "upload_loop", wait_for_shutdown)
    monkeypatch.setattr(Recorder, "health_loop", wait_for_shutdown)

    async def run():
        loop = asyncio.get_running_loop()
        monkeypatch.setattr(loop, "add_signal_handler", lambda sig, handler: handlers.__setitem__(sig, handler))
        monkeypatch.setattr(loop, "remove_signal_handler", lambda sig: handlers.pop(sig))
        await asyncio.wait_for(recorder_module.main(), 3)
    asyncio.run(run())
    assert set(started) == {"BTC05M", "BTC15M"}
    assert not handlers
    for series in ("BTC05M", "BTC15M"):
        directory = recording_root(tmp_path, series)
        assert (directory / "catalog.sqlite").exists()
        assert json.loads((directory / "status.json").read_text())["series"] == series
        with (directory / "recorder.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_lock_contention_stops_startup_before_spool_recovery(tmp_path, monkeypatch):
    import fcntl
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("CONTRACT_SERIES", "BTC05M,BTC15M")
    directory = tmp_path / "btc15m"
    directory.mkdir()
    with (directory / "recorder.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            asyncio.run(recorder_module.main())
    assert not (tmp_path / "catalog.sqlite").exists()
    assert not (tmp_path / "spool").exists()
