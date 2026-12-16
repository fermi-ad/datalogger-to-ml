#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Live ACNET readings through a DPM subscription, written as the nanny's long Parquet files, one per window.

`datalogger-to-ml live` subscribes to every request in the list and runs until stopped. A request such as
C:5LL80H@P,1000,true, with no <-LOGGER source, is served live at its own event, so the nanny's list works as is.
Each reading goes into the window of its own timestamp. A window's file is written once the window has ended (plus
SLACK), built in the workbench and delivered by atomic rename, named as the nanny names files:
START DURATION-<list name>-<version>.parquet, e.g. 20261216T200000ZPT1H-live-1_2_0.parquet.

- A list name is required, so live files never count as a logger list's windows.
- Missed time is never read again: DPM serves the present only. Run it beside the logger pulls, not instead.
- A stream error, the subscription's end, or a stall (no reading for `stall` seconds) is met by subscribing
  again, after RETRY_PAUSE x (failures in a row + 1) seconds. After MAX_TRIES subscriptions in a row with no
  reading, the run ends with status 1; a SIGINT or SIGTERM ends it with status 0. Either way the windows begun so
  far are delivered. A later run writing into a window that already has a file merges with it, dropping
  repeated (device, Timestamps) rows, so a restart loses only the time it was down.
- Readings with a nonzero ACNET status are listed in the file's metadata (datalogger_to_ml.status_replies, JSON:
  request -> ["facility error", ...]), as in epics_data.
- The backend is made without credentials: reads need none, and nothing here can write a setting.
"""

import json
import logging
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from os import makedirs
from pathlib import Path

import pacsys
import pandas as pd
import pyarrow.parquet as pq
from pacsys.types import ValueType

from . import epics_data, nanny

logger = logging.getLogger(__name__)

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
SLACK = timedelta(seconds=5)  # a window is written this long after its end, for late readings (untested)
DEFAULT_STALL = 120.0         # s with no reading before the stream is taken as stalled (untested guess)
RETRY_PAUSE = 5.0             # s before subscribing again, times the failures in a row plus one (untested)
MAX_TRIES = 10                # subscriptions in a row with no reading before the run ends (untested)


def window_start(moment, duration):
    """Start of the UTC-aligned window of length duration that holds moment."""
    return EPOCH + ((moment - EPOCH) // duration) * duration


def take(reading, windows, duration, warned):
    """File one reading into windows: {start: (points {series: [(seconds, value)]}, statuses {request: set})}.

    A scalar goes under its request, an array as request[i] (as dpm_data names array elements). A nonzero status
    is noted; a type with no numbers (text, alarm blocks) is skipped, with one warning per request."""
    moment = reading.timestamp or datetime.now(timezone.utc)
    points, statuses = windows.setdefault(window_start(moment, duration), (defaultdict(list), defaultdict(set)))
    if reading.error_code:
        statuses[reading.drf].add(f'{reading.facility_code} {reading.error_code}')
    if not reading.ok:
        return
    t = moment.timestamp()
    if reading.value_type == ValueType.SCALAR:
        points[reading.drf].append((t, float(reading.value)))
    elif reading.value_type == ValueType.SCALAR_ARRAY:
        for i, value in enumerate(reading.value):
            points[f'{reading.drf}[{i}]'].append((t, float(value)))
    elif reading.drf not in warned:
        warned.add(reading.drf)
        logger.warning('%s: %s readings have no numbers to record; skipped', reading.drf, reading.value_type.value)


def deliver_window(start, duration, points, statuses, outputs_directory, workbench, tail):
    """Write one window's table and deliver it, merged with the file an earlier run left for the same window."""
    name = f'{nanny.name_output_file(start, duration)}-{tail}.parquet'
    directory = nanny.create_structured_path(outputs_directory, start)
    makedirs(directory, exist_ok=True)
    destination = Path(directory).joinpath(name)
    table = epics_data.table_of(points)
    statuses = {request: set(codes) for request, codes in statuses.items()}
    if destination.exists():
        old = pq.read_table(destination)
        meta = old.schema.metadata or {}
        for request, codes in json.loads(meta.get(b'datalogger_to_ml.status_replies', b'{}')).items():
            statuses.setdefault(request, set()).update(codes)
        table = (pd.concat([old.to_pandas(), table], ignore_index=True)
                 .drop_duplicates(['device', 'Timestamps'])
                 .sort_values(['device', 'Timestamps'], kind='stable', ignore_index=True))
    work = Path(workbench).joinpath(name)
    epics_data.write_parquet(table, work, [], {r: sorted(c) for r, c in statuses.items()}, source='live')
    nanny.deliver(work, destination)
    logger.info('Delivered %s: %s rows', name, len(table))


def stream(requests, take_one, flush, stopping, stall, dpm_host=None):
    """One subscription, its readings passed to take_one and finished windows flushed each second, until a signal
    (returns None) or a stall, a stream error, or the subscription's end (returns the cause, as text)."""
    last = time.monotonic()
    try:
        with pacsys.dpm(host=dpm_host, auth=None) as backend, backend.subscribe(requests) as sub:
            while not stopping:
                for reading, _ in sub.readings(timeout=1.0):
                    last = time.monotonic()
                    take_one(reading)
                flush()
                if sub.exc is not None or sub.stopped:
                    raise sub.exc or RuntimeError('the subscription ended')
                if time.monotonic() - last > stall:
                    return f'no reading for {stall:g} s'
    except Exception as error:  # noqa: BLE001 - any stream failure is handled the same way: subscribe again
        return f'{type(error).__name__}: {error}'
    return None


def record(requests, duration, outputs_directory, workbench, tail, stall=DEFAULT_STALL, dpm_host=None,
           tries=MAX_TRIES, pause=RETRY_PAUSE):
    """Subscribe and deliver windows until stopped, subscribing again after a stall or stream error (pause x
    the number of subscriptions in a row that brought no reading, plus one). Returns 0 when stopped by a signal,
    1 after `tries` subscriptions in a row with no reading; the windows begun so far are delivered either way."""
    stopping, windows, warned, seen = [], {}, set(), [0]
    previous = {s: signal.signal(s, lambda signum, _: stopping.append(signum)) for s in (signal.SIGINT, signal.SIGTERM)}

    def take_one(reading):
        seen[0] += 1
        take(reading, windows, duration, warned)

    def flush(final=False):
        now = datetime.now(timezone.utc)
        for start in sorted(w for w in windows if final or w + duration + SLACK <= now):
            deliver_window(start, duration, *windows.pop(start), outputs_directory, workbench, tail)

    logger.info('Live: %s requests, windows of %s', len(requests), duration)
    failed = 0
    try:
        while not stopping:
            before = seen[0]
            cause = stream(requests, take_one, flush, stopping, stall, dpm_host)
            if cause is None:
                break
            failed = 0 if seen[0] > before else failed + 1
            if failed >= tries:
                logger.error('Stream lost (%s); %s subscriptions in a row brought no reading: ending the run',
                             cause, failed)
                return 1
            wait = pause * (failed + 1)
            logger.warning('Stream lost (%s); subscribing again in %g s', cause, wait)
            end = time.monotonic() + wait
            while not stopping and time.monotonic() < end:
                time.sleep(max(0.0, min(1.0, end - time.monotonic())))
        logger.info('Stopped by signal %s', stopping[0])
        return 0
    finally:
        flush(final=True)
        for s, handler in previous.items():
            signal.signal(s, handler)


def run(**kwargs):
    """CLI entry: the nanny's config, request list, list name, output path, and workbench; `duration` sets the
    window (default PT1H); `stall` and `dpm-host` come from the CLI or the config's `live:` section."""
    config = nanny.load_config()
    nanny.config_logging(nanny.get_log_level(kwargs, config))
    requests_list, version = nanny.get_request_list(kwargs, config)
    list_name = nanny.get_list_name(kwargs, config)
    if list_name is None:
        sys.exit('live needs a list name (--list-name or local.name), so its files never count as a logger list\'s.')
    duration = nanny.get_duration_config(kwargs, config) or timedelta(hours=1)
    if not isinstance(duration, timedelta) or duration <= timedelta(0):
        sys.exit(f'duration {duration} must be a fixed, positive length (no months or years).')
    live_config = config.get('live') or {}
    stall = float(kwargs.get('stall', live_config.get('stall', DEFAULT_STALL)))
    dpm_host = kwargs.get('dpm-host', kwargs.get('dpm_host', live_config.get('dpm-host')))
    outputs_directory = nanny.get_output_path(kwargs, config) or Path('.')
    workbench = nanny.get_workbench(kwargs, config)
    makedirs(workbench, exist_ok=True)
    requests = epics_data.read_requests(requests_list)
    tail = f'{list_name}-{version.replace(".", "_")}'
    sys.exit(record(requests, duration, outputs_directory, workbench, tail, stall, dpm_host))
