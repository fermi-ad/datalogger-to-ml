"""live with pacsys's FakeBackend: no network."""

import json
import os
import signal
import threading
from datetime import datetime, timedelta, timezone

import numpy as np
import pyarrow.parquet as pq
import pytest
from pacsys.testing import FakeBackend
from pacsys.types import Reading, ValueType

from datalogger_to_ml import live

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
T0 = datetime(2026, 11, 29, 20, 0, tzinfo=UTC)
LEVEL, ARRAY = 'C:5LL80H@P,1000,true', 'C:ARRAY@P,1000,true'
TAIL = 'live-1_2_0'


def files(root):
    return sorted(p.relative_to(root).as_posix() for p in root.rglob('*.parquet'))


def reading(drf, value, t, value_type=ValueType.SCALAR, **status):
    return Reading(drf=drf, value_type=value_type, value=value, timestamp=t, **status)


def test_window_start():
    assert live.window_start(T0 + timedelta(seconds=59.9), MINUTE) == T0
    assert live.window_start(T0 + MINUTE, MINUTE) == T0 + MINUTE
    assert live.window_start(T0 + timedelta(minutes=30), timedelta(hours=1)) == T0


def test_take_files_by_timestamp_splits_arrays_and_notes_statuses(caplog):
    windows, warned = {}, set()
    for r in (reading(LEVEL, 18.7, T0 + timedelta(seconds=59)),
              reading(LEVEL, 18.8, T0 + MINUTE),
              reading(ARRAY, np.array([1.0, 2.0]), T0, ValueType.SCALAR_ARRAY),
              reading('C:BAD@P,1000,true', None, T0, facility_code=17, error_code=-8),
              reading('C:TEXT@P,1000,true', 'on', T0, ValueType.TEXT),
              reading('C:TEXT@P,1000,true', 'on', T0, ValueType.TEXT)):
        live.take(r, windows, MINUTE, warned)
    assert sorted(windows) == [T0, T0 + MINUTE]
    points, statuses = windows[T0]
    assert points[LEVEL] == [((T0 + timedelta(seconds=59)).timestamp(), 18.7)]
    assert set(points) == {LEVEL, ARRAY + '[0]', ARRAY + '[1]'}
    assert statuses == {'C:BAD@P,1000,true': {'17 -8'}}
    assert caplog.text.count('C:TEXT') == 1


def test_deliver_window_merges_with_an_earlier_file(tmp_path):
    out, bench = tmp_path / 'out', tmp_path / 'bench'
    bench.mkdir()
    t = T0.timestamp()
    live.deliver_window(T0, MINUTE, {LEVEL: [(t, 1.0), (t + 1, 2.0)]}, {}, out, bench, TAIL)
    live.deliver_window(T0, MINUTE, {LEVEL: [(t + 1, 2.0), (t + 2, 3.0)]}, {'C:BAD': {'17 -8'}}, out, bench, TAIL)
    assert files(out) == ['202611/29/20261129T200000ZPT1M-live-1_2_0.parquet']
    table = pq.read_table(out / files(out)[0])
    assert table.column('Data').to_pylist() == [1.0, 2.0, 3.0]
    assert table.column('Timestamps').to_pylist() == [round(t * 1e6) + k * 1_000_000 for k in range(3)]
    meta = table.schema.metadata
    assert meta[b'datalogger_to_ml.source'] == b'live'
    assert json.loads(meta[b'datalogger_to_ml.status_replies']) == {'C:BAD': ['17 -8']}
    assert not list(bench.iterdir())


def run_record(tmp_path, monkeypatch, emit, **options):
    """record() with FakeBackends: the first is fed by emit; any later subscription gets a fresh, silent one."""
    first, made = FakeBackend(), []

    def dpm(host=None, auth=None):
        made.append(first if not made else FakeBackend())
        return made[-1]

    monkeypatch.setattr(live.pacsys, 'dpm', dpm)

    def feed():
        assert first.wait_for_subscription(LEVEL, timeout=5)
        emit(first)

    threading.Thread(target=feed, daemon=True).start()
    out, bench = tmp_path / 'out', tmp_path / 'bench'
    bench.mkdir()
    status = live.record([LEVEL, ARRAY], MINUTE, out, bench, TAIL, **{'pause': 0, **options})
    return status, out, len(made)


def test_record_subscribes_again_after_a_stall_and_gives_up_after_tries(tmp_path, monkeypatch):
    def emit(backend):
        backend.emit_reading(LEVEL, 1.0, timestamp=T0)
        backend.emit_reading(LEVEL, 2.0, timestamp=T0 + MINUTE)

    status, out, subscriptions = run_record(tmp_path, monkeypatch, emit, stall=0.3, tries=2)
    assert status == 1
    assert subscriptions == 3  # the fed one, then two in a row with no reading
    assert files(out) == ['202611/29/20261129T200000ZPT1M-live-1_2_0.parquet',
                          '202611/29/20261129T200100ZPT1M-live-1_2_0.parquet']


def test_record_subscribes_again_after_a_stream_error(tmp_path, monkeypatch, caplog):
    def emit(backend):
        backend.emit_reading(LEVEL, 1.0, timestamp=T0)
        backend.emit_error(ConnectionError('dropped'))

    status, out, subscriptions = run_record(tmp_path, monkeypatch, emit, stall=0.3, tries=1)
    assert status == 1
    assert subscriptions == 2
    assert 'ConnectionError: dropped' in caplog.text
    assert len(files(out)) == 1


def test_record_ends_cleanly_on_sigint_and_restores_the_handler(tmp_path, monkeypatch):
    before = signal.getsignal(signal.SIGINT)

    def emit(backend):
        backend.emit_reading(LEVEL, 1.0, timestamp=T0)
        threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT)).start()

    status, out, subscriptions = run_record(tmp_path, monkeypatch, emit)
    assert (status, subscriptions) == (0, 1)
    assert len(files(out)) == 1
    assert signal.getsignal(signal.SIGINT) is before


def test_run_needs_a_list_name(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / 'requests.txt').write_text(LEVEL + '\n')
    with pytest.raises(SystemExit, match='list name'):
        live.run(requests_list=str(tmp_path / 'requests.txt'))
