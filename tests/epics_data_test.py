"""epics_data with a fake gateway client: py-gql-acsys is never imported here."""

import fcntl
import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
import pyarrow.parquet as pq
import pytest

from datalogger_to_ml import epics_data, nanny

UTC = timezone.utc
HOUR = timedelta(hours=1)
T0 = datetime(2026, 11, 29, tzinfo=UTC)
FAST = {'request-pause': 0, 'retry-pause': 0, 'retries': 2, 'breaker': 3, 'max-failed': 1, 'request-timeout': 5}


def point(t, value=None, status=None):
    result = SimpleNamespace(scalar_value=value) if status is None else SimpleNamespace(status=status)
    return SimpleNamespace(timestamp=t, result=result)


class FakeSub:
    def __init__(self, replies, error=None, hang=False):
        self.replies, self.error, self.hang, self.closed = replies, error, hang, threading.Event()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self.closed.set()

    def __iter__(self):
        for reply in self.replies:
            yield reply
        if self.hang:
            self.closed.wait(10)  # a stalled stream: only close() ends it
            return
        if self.error:
            raise self.error


class FakeClient:
    """behavior: {request: list of 'ok' | 'fail' | 'hang' | 'status', one per try (the last repeats)}."""

    def __init__(self, behavior):
        self.behavior, self.calls, self.closed = behavior, [], False

    def subscribe(self, request, start, end):
        self.calls.append(request)
        plan = self.behavior.get(request, ['ok'])
        kind = plan[min(self.calls.count(request) - 1, len(plan) - 1)]
        s = start
        if kind == 'ok':
            return FakeSub([SimpleNamespace(ref_id=0, data=[point(s - 30, 1.0), point(s + 10, 2.0), point(s + 10, 2.0)])])
        if kind == 'status':
            return FakeSub([SimpleNamespace(ref_id=0, data=[point(s, status=-13)])])
        if kind == 'hang':
            return FakeSub([], hang=True)
        return FakeSub([], error=ConnectionError('connection closed'))

    def close(self):
        self.closed = True


def run(tmp_path, behavior, requests=('A:ONE@P,1000,true', 'A:TWO@P,1000,true'), cfg=FAST):
    (tmp_path / 'epics.txt').write_text('# comment\n\n' + '\n'.join(requests) + '\n')
    client = FakeClient(behavior)
    out = tmp_path / 'out.parquet'
    summary = epics_data.get_data(T0, T0 + HOUR, tmp_path / 'epics.txt', out, cfg,
                                  client_factory=lambda: client, sleep=lambda _: None)
    return summary, out, client


def test_long_table_with_prior_value_and_no_repeats(tmp_path):
    summary, out, client = run(tmp_path, {})
    table = pd.read_parquet(out)
    assert list(table.columns) == ['device', 'Timestamps', 'Data']
    assert table.Timestamps.dtype == 'int64'
    first = table[table.device == 'A:ONE@P,1000,true']
    # the value before the window is kept (the archive's last value), the repeated point once
    assert first.Timestamps.tolist() == [round((T0.timestamp() - 30) * 1e6), round((T0.timestamp() + 10) * 1e6)]
    assert summary == {'read': 2, 'failed': [], 'status_replies': {}, 'points': 4}
    assert client.closed
    assert pq.read_schema(out).metadata[b'datalogger_to_ml.source'] == b'epics'


def test_transport_failure_retried(tmp_path):
    summary, out, client = run(tmp_path, {'A:ONE@P,1000,true': ['fail', 'ok']})
    assert summary['failed'] == [] and client.calls.count('A:ONE@P,1000,true') == 2


def test_failed_channel_within_max_failed_is_listed_in_metadata(tmp_path):
    summary, out, _ = run(tmp_path, {'A:ONE@P,1000,true': ['fail']})
    assert summary['failed'] == ['A:ONE@P,1000,true']
    meta = pq.read_schema(out).metadata
    assert json.loads(meta[b'datalogger_to_ml.failed_requests']) == ['A:ONE@P,1000,true']
    assert set(pd.read_parquet(out).device) == {'A:TWO@P,1000,true'}


def test_too_many_failures_write_no_file(tmp_path):
    with pytest.raises(epics_data.IncompleteWindow):
        run(tmp_path, {'A:ONE@P,1000,true': ['fail'], 'A:TWO@P,1000,true': ['fail']}, cfg={**FAST, 'breaker': 9})
    assert not (tmp_path / 'out.parquet').exists()


def test_breaker_stops_early_and_writes_nothing(tmp_path):
    requests = [f'A:N{i}@P,1000,true' for i in range(10)]
    with pytest.raises(epics_data.GatewayDown):
        run(tmp_path, {r: ['fail'] for r in requests}, requests=requests)
    assert not (tmp_path / 'out.parquet').exists()


def test_breaker_counts_only_failures_in_a_row(tmp_path):
    requests = ['A:F1', 'A:F2', 'A:OK', 'A:F3', 'A:F4']
    behavior = {r: ['fail'] for r in requests if 'F' in r}
    summary, _, _ = run(tmp_path, behavior, requests=requests, cfg={**FAST, 'max-failed': 9})
    assert summary['failed'] == ['A:F1', 'A:F2', 'A:F3', 'A:F4']


def test_status_reply_is_an_answer_not_a_failure(tmp_path):
    summary, out, _ = run(tmp_path, {'A:ONE@P,1000,true': ['status']})
    assert summary['failed'] == [] and summary['status_replies'] == {'A:ONE@P,1000,true': [-13]}


def test_stalled_stream_times_out(tmp_path):
    summary, _, client = run(tmp_path, {'A:ONE@P,1000,true': ['hang']}, cfg={**FAST, 'request-timeout': 0.2})
    assert summary['failed'] == ['A:ONE@P,1000,true']
    assert client.calls.count('A:ONE@P,1000,true') == 2


def test_settings_defaults_and_overrides():
    cfg = epics_data.settings({'breaker': 2})
    assert cfg['breaker'] == 2 and cfg['retries'] == epics_data.DEFAULTS['retries']


# ---- isolation of two request lists sharing one output tree -------------------------------------------------

def test_list_of_names():
    assert nanny.list_of('20261201T180000ZPT1H-1_1_0.parquet', '.parquet') is None
    assert nanny.list_of('20261201T180000ZPT1H-epics-1_0_0.parquet', '.parquet') == 'epics'
    assert nanny.list_of('20261201T180000ZPT1H-epics-1_0_0.parquet.partial', '.parquet') is False
    assert nanny.list_of('20261201T180000ZPT1H-a-b-c.parquet', '.parquet') is False


def test_lists_never_see_each_others_files(tmp_path):
    day = tmp_path / '202612' / '01'
    day.mkdir(parents=True)
    (day / '20261201T180000ZPT1H-1_1_0.parquet').touch()
    (day / '20261201T190000ZPT1H-epics-1_0_0.parquet').touch()
    acnet = nanny.existing_windows(tmp_path, '.parquet')
    epics = nanny.existing_windows(tmp_path, '.parquet', 'epics')
    t18 = datetime(2026, 12, 1, 18, tzinfo=UTC)
    assert acnet == {(t18, HOUR)} and epics == {(t18 + HOUR, HOUR)}
    assert nanny.window_present(tmp_path, t18, HOUR, '.parquet')
    assert not nanny.window_present(tmp_path, t18, HOUR, '.parquet', 'epics')


def _nanny(tmp_path, monkeypatch, fake_epics, **extra):
    monkeypatch.chdir(tmp_path)
    (tmp_path / 'epics.txt').write_text('A:ONE@P,1000,true\n')
    monkeypatch.setattr(nanny.epics_data, 'get_data', fake_epics)
    monkeypatch.setattr(nanny.dpm_data, 'get_data', lambda **_: pytest.fail('ACNET reader called for EPICS'))
    start = (datetime.now(UTC) - 3 * HOUR).replace(minute=0, second=0, microsecond=0)
    nanny.get_data(output_path=tmp_path / 'out', requests_list='epics.txt', output_format='parquet',
                   source='epics', list_name='epics', start_time=start.strftime('%Y%m%dT%H%M%SZ'),
                   retry_empty=0, claims=str(tmp_path / 'claims'), **extra)
    return sorted((tmp_path / 'out').rglob('*.parquet'))


def _write(start, end, device_file, output_file, config=None):
    pd.DataFrame({'device': ['A:ONE'], 'Timestamps': [1], 'Data': [1.0]}).to_parquet(output_file)


def test_epics_run_ignores_acnet_files_and_names_its_own(tmp_path, monkeypatch):
    out = tmp_path / 'out'
    t = (datetime.now(UTC) - 2 * HOUR).replace(minute=0, second=0, microsecond=0)
    d = nanny.create_structured_path(out, t)
    d.mkdir(parents=True)
    (d / f'{nanny.name_output_file(t, HOUR)}-1_1_0.parquet').touch()  # an ACNET hour
    files = _nanny(tmp_path, monkeypatch, _write)
    epics = [f.name for f in files if '-epics-' in f.name]
    assert len(epics) >= 3 and all(f.endswith('-epics-v0_1_0.parquet') for f in epics)


def test_incomplete_window_is_skipped_and_run_goes_on(tmp_path, monkeypatch):
    calls = []

    def flaky(start, *args, **kwargs):
        calls.append(start)
        if len(calls) == 1:
            raise epics_data.IncompleteWindow('too many failed')
        _write(start, *args, **kwargs)

    files = _nanny(tmp_path, monkeypatch, flaky)
    assert len(calls) >= 3 and len(files) == len(calls) - 1


def test_gateway_down_stops_the_run_without_files(tmp_path, monkeypatch):
    calls = []

    def down(start, *args, **kwargs):
        calls.append(start)
        raise epics_data.GatewayDown('breaker')

    with pytest.raises(SystemExit):
        _nanny(tmp_path, monkeypatch, down)
    assert len(calls) == 1 and not list((tmp_path / 'out').rglob('*.parquet'))
    assert not list((tmp_path / 'workbench').glob('*'))


def test_claims_are_per_list(tmp_path, monkeypatch):
    """An ACNET claim on an hour does not stop the EPICS run from pulling it."""
    t = (datetime.now(UTC) - 2 * HOUR).replace(minute=0, second=0, microsecond=0)
    (tmp_path / 'claims').mkdir()
    fd = os.open(tmp_path / 'claims' / f'{nanny.name_output_file(t, HOUR)}.lock', os.O_CREAT | os.O_RDWR)
    fcntl.flock(fd, fcntl.LOCK_EX)
    try:
        files = _nanny(tmp_path, monkeypatch, _write)
    finally:
        os.close(fd)
    assert any(f.name.startswith(nanny.name_output_file(t, HOUR)) for f in files)


def test_epics_needs_a_list_name(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit):
        nanny.get_data(output_path=tmp_path, requests_list='x.txt', output_format='parquet', source='epics')


def test_deadline_stops_starting_windows(tmp_path, monkeypatch):
    calls = []

    def slow(start, *args, **kwargs):
        calls.append(start)
        time.sleep(0.2)
        _write(start, *args, **kwargs)

    _nanny(tmp_path, monkeypatch, slow, deadline='PT0.1S')
    assert len(calls) == 1



def test_archive_answering_no_channel_with_data_writes_no_file(tmp_path):
    # 2026-12-10 20Z: the archive answered every channel with -3312 and an empty hour file was written
    requests = [f'A:N{i}@P,1000,true' for i in range(10)]
    with pytest.raises(epics_data.IncompleteWindow):
        run(tmp_path, {r: ['status'] for r in requests}, requests=requests)
    assert not (tmp_path / 'out.parquet').exists()


def test_status_only_channels_never_cost_the_others_their_data(tmp_path, caplog):
    # retired or mistyped PVs, many and in a row: one channel with data is enough for the file
    requests = [f'A:S{i}' for i in range(8)] + ['A:OK']
    summary, out, _ = run(tmp_path, {r: ['status'] for r in requests if 'S' in r}, requests=requests)
    assert summary['failed'] == [] and len(summary['status_replies']) == 8
    assert set(pd.read_parquet(out).device) == {'A:OK'}
    assert sum('answered only with status' in m for m in caplog.messages) == 8


def test_status_only_channels_do_not_trip_the_breaker_with_failures(tmp_path):
    requests = ['A:S1', 'A:F1', 'A:S2', 'A:F2', 'A:S3', 'A:OK']
    behavior = {r: ['status' if 'S' in r else 'fail'] for r in requests if 'OK' not in r}
    summary, _, _ = run(tmp_path, behavior, requests=requests, cfg={**FAST, 'breaker': 3, 'max-failed': 9})
    assert summary['failed'] == ['A:F1', 'A:F2']
