import datetime
import logging
import math

import numpy as np
import pandas as pd
import pytest
from pacsys.types import Reading, ValueType

from datalogger_to_ml.dpm_data import dpm_data
from datalogger_to_ml.dpm_data.dpm_data import (
    IMPLEMENTED_OUTPUT_FORMATS, OUTPUT_FORMATS, WINDOW_SLACK_US, _open_output, _reading_to_frame, _with_source,
    to_microseconds, window_of_source)

T0_US = 1_795_284_000_000_000  # 2026-11-21 18:00 UTC, in microseconds
HOUR_US = 3_600_000_000
WINDOW = (T0_US, T0_US + HOUR_US)


def _timed(drf, data, micros):
    return Reading(drf=drf, value_type=ValueType.TIMED_SCALAR_ARRAY,
                   value={'data': np.asarray(data, dtype=float), 'micros': np.asarray(micros, dtype=np.int64)})


def test_local_to_utc_ms():
    now = datetime.datetime.now()
    assert dpm_data.local_to_utc_ms(now) == math.floor(now.timestamp() * 1000)


def test_generate_data_source():
    start, end = (datetime.datetime.fromisoformat(f'2021-02-01 {h}:00:00') for h in (19, 20))
    assert dpm_data.generate_data_source(start, end, None) == \
        f'LOGGER:{dpm_data.local_to_utc_ms(start)}:{dpm_data.local_to_utc_ms(end)}'


def test_compare_device_lists(tmp_path):
    devices, replies = ['G:AMANDA'], [True]
    assert dpm_data.compare_device_list(['/G:AMANDA'], devices, replies)
    assert dpm_data.compare_device_list([], devices, replies) is False
    assert dpm_data.compare_device_list(['/G:AMANDA'], [], replies) is False
    with pd.HDFStore(tmp_path / 'w.h5') as hdf:
        hdf.append(devices[0], pd.DataFrame({'Timestamps': [1612224000000], 'Data': [17.5]}))
        assert dpm_data.compare_hdf_device_list(hdf, devices, replies)
        assert dpm_data.compare_hdf_device_list(hdf, [], replies) is False


def test_open_output(tmp_path):
    assert IMPLEMENTED_OUTPUT_FORMATS.items() <= OUTPUT_FORMATS.items()
    with _open_output(tmp_path / 'w.h5', 'hdf5') as store:
        assert isinstance(store, pd.HDFStore)
    with _open_output(tmp_path / 'w.parquet', 'parquet'):
        pass
    assert list(pd.read_parquet(tmp_path / 'w.parquet').columns) == ['device', 'Timestamps', 'Data']
    with pytest.raises(NotImplementedError), _open_output(tmp_path / 'w.csv', 'csv'):
        pass
    with pytest.raises(ValueError, match='Unknown output format'), _open_output(tmp_path / 'w.xyz', 'xyz'):
        pass


def test_with_source():
    assert _with_source('M:OUTTMP', 'LOGGER:1:2') == 'M:OUTTMP<-LOGGER:1:2'
    assert _with_source('M:OUTTMP<-LOGGERDURATION:60000', 'LOGGER:1:2') == 'M:OUTTMP<-LOGGERDURATION:60000'


def test_reading_to_frame():
    t0 = 1_763_000_000_000_000  # microseconds, November 2025
    scalar = _reading_to_frame(_timed('A', [1.0, 2.0, 3.0], [t0, t0 + 10, t0 + 20]))
    assert list(scalar.columns) == ['Timestamps', 'Data']
    assert list(scalar['Data']) == [1.0, 2.0, 3.0] and list(scalar['Timestamps']) == [t0, t0 + 10, t0 + 20]
    status = _reading_to_frame(_timed('S.STATUS.ON', [1.0], [t0 // 1000]))  # pacsys stamps these in ms
    assert list(status['Timestamps']) == [t0]
    array = _reading_to_frame(_timed('B', [[1, 2], [3, 4]], [t0, t0 + 10]))
    assert list(array.columns) == ['Timestamps', 'Data[0]', 'Data[1]'] and list(array['Data[1]']) == [2, 4]
    assert _reading_to_frame(Reading(drf='C', error_code=-6, message='no such device')) is None


def test_reading_to_frame_converts_and_warns(caplog):
    """A millisecond device is converted, logged at DEBUG, and listed for the pull's summary line; an
    out-of-window one is written anyway, with a warning."""
    caplog.set_level(logging.DEBUG, logger='datalogger_to_ml.dpm_data.dpm_data')
    converted = []
    status = _reading_to_frame(_timed('S:X.STATUS.ON', [0.0, 1.0], [T0_US // 1000, T0_US // 1000 + 1000]),
                               WINDOW, 'S:X.STATUS.ON@P,1000,true', converted)
    assert converted == [('S:X.STATUS.ON@P,1000,true', 'ms')]
    assert list(status['Timestamps']) == [T0_US, T0_US + 1_000_000]
    stray = _reading_to_frame(_timed('A', [1.0, 2.0], [T0_US, T0_US + 2 * HOUR_US]), WINDOW, 'A@P,1000,true')
    assert list(stray['Timestamps']) == [T0_US, T0_US + 2 * HOUR_US] and list(stray['Data']) == [1.0, 2.0]
    logged = {(r.levelname, r.getMessage()) for r in caplog.records}
    assert ('DEBUG', 'S:X.STATUS.ON@P,1000,true: logger stamps arrived in ms; converted to microseconds') in logged
    assert ('WARNING', 'A@P,1000,true: 1 of 2 stamps fall outside the requested window; written as received') in logged


def test_read_logger_writes_each_device(monkeypatch):
    """One batch read; good devices are written under their request name, failures are reported."""
    asked = {}

    class Backend:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def get_many(self, drfs, timeout=None):
            asked['drfs'], asked['timeout'] = drfs, timeout
            return [_timed(drfs[0], [1.0, 2.0], [10, 20]), Reading(drf=drfs[1], error_code=-6, message='no such device')]

    class Store(dict):
        def append(self, key, frame):
            self[key] = pd.concat([self[key], frame]) if key in self else frame

    monkeypatch.setattr(dpm_data.pacsys, 'dpm', lambda host=None: Backend())
    calls = []
    monkeypatch.setattr(dpm_data, 'compare_device_list', lambda keys, devices, replies: calls.append((list(keys), replies)))
    store = Store()
    dpm_data._read_logger(['A:GOOD', 'B:BAD'], store, 'LOGGER:1:2')
    assert asked == {'drfs': ['A:GOOD<-LOGGER:1:2', 'B:BAD<-LOGGER:1:2'], 'timeout': dpm_data.DEFAULT_TIMEOUT}
    assert list(store) == ['A:GOOD'] and list(store['A:GOOD']['Data']) == [1.0, 2.0]
    assert calls == [(['A:GOOD'], [True, 'no such device'])]


@pytest.mark.parametrize('unit, factor', [('us', 1), ('ms', 1e-3), ('s', 1e-6), ('ns', 1e3)])
def test_to_microseconds_picks_the_unit_the_window_fits(unit, factor):
    """Stamps in any of the four units come back in microseconds, the unit named."""
    micros = T0_US + np.arange(0, HOUR_US, 1_000_000)
    out, found, n_outside = to_microseconds(np.round(micros * factor).astype('int64'), WINDOW)
    assert found == unit and n_outside == 0
    assert np.abs(out - micros).max() <= (1_000_000 if unit == 's' else 1)


def test_to_microseconds_keeps_what_no_unit_fits():
    """A reply for the wrong day fits no unit, and one stray among good stamps changes no unit: both are kept as
    received, and the strays counted."""
    wrong_day = [T0_US - 86_400_000_000, T0_US - 86_399_000_000]
    assert to_microseconds(wrong_day, WINDOW)[1:] == ('us', 2)
    one_stray = [T0_US, T0_US + 1_000_000, T0_US + 2 * HOUR_US]
    out, found, n_outside = to_microseconds(one_stray, WINDOW)
    assert (found, n_outside, list(out)) == ('us', 1, one_stray)


def test_to_microseconds_slack_and_no_window():
    edge = [T0_US - WINDOW_SLACK_US + 1, T0_US + HOUR_US + WINDOW_SLACK_US - 1]
    assert to_microseconds(edge, WINDOW)[2] == 0
    out, found, n_outside = to_microseconds([T0_US // 1000], None)  # no window: the 1e15 floor decides
    assert list(out) == [T0_US] and (found, n_outside) == ('us', 0)


def test_window_of_source():
    assert window_of_source('LOGGER:1795284000000:1795287600000') == WINDOW
    assert window_of_source('LOGGERDURATION:3600000') is None
    assert window_of_source(None) is None
