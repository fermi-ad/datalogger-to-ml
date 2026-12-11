#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Archived EPICS history through the ACSys GraphQL API, written as the nanny's long Parquet table.

DPM serves the ACNET data loggers but not EPICS history (a LOGGER request for an EPICS PV returns DBM_NOPROP), so
an EPICS request list is read through py-gql-acsys instead (fermi-ad/py-gql-acsys, installed only in the pixi
`epics` environment). The import happens inside default_client(), so the ACNET path never loads it and never
fails for its lack.

Failsafe rules, so that a troubled gateway costs at most the EPICS hours it touches and never an ACNET hour:

- One request per channel, one at a time, with a pause between them; never in parallel. The gateway drops long
  or concurrent requests.
- Each request has a wall-clock limit (request_timeout): a timer closes the subscription, which ends it with an
  error, so a stalled stream cannot hang the run. A transport failure (timeout, dropped connection) is tried
  again (retries, retry_pause x try number).
- A circuit breaker: after `breaker` channels in a row fail every try, the gateway is taken as down; GatewayDown
  is raised, no file is written, and the nanny stops its run, so the hour is asked again on the next run instead
  of being hammered now.
- A window with more than `max_failed` channels failed (after retries) raises IncompleteWindow: no file, so the
  next run asks again. With max_failed or fewer, the file is written and the failed requests are listed in its
  Parquet metadata (key datalogger_to_ml.failed_requests, JSON), so a reader or the catalog can see them.
- A status reply from the archive (e.g. an unknown PV) is the archive's answer, not a transport failure: the
  channel counts as read, with no points, and the status goes in the metadata (datalogger_to_ml.status_replies).
  It is not asked again, and it counts toward neither the breaker nor max-failed: a renamed, retired, or mistyped
  PV answers with a status every hour, and must not cost the other channels their data. Each channel answered
  only with a status (no points) is logged as a warning by name, so a bad entry in the request list shows on
  its first hour.
- A window in which no channel answered with any point raises IncompleteWindow: no file, and the next run asks
  again. Every live channel has at least one point, since the archive also returns the last value before the
  window, so such a window means the archive itself is broken (2026-12-10: status -3312 for every channel, for any
  window). One channel with points is enough for the file to be written.
- Reads are anonymous: no login, and nothing here can write a setting.

The archive records on change. Asked for a window, it also returns the last value before the window starts,
stamped at its own time, so each hour's file stands alone; the catalog counts that point as outside the window.
Stamps are microseconds since the epoch (UTC), as in the ACNET files.
"""

import json
import logging
import threading
import time

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

# Defaults; every one can be set in the config's `epics:` section. All are untested guesses except where noted.
DEFAULTS = {
    'request-timeout': 300.0,  # s per channel and window: an hour took 5-15 s, a day up to ~20 s (2026-12-01)
    'retries': 3,              # tries per channel (untested guess)
    'retry-pause': 3.0,        # s, times the try number
    'request-pause': 0.5,      # s between channels, to keep the load gentle
    'breaker': 5,              # channels in a row failing every try: the gateway is taken as down
    'max-failed': 5,           # channels that may fail in a window with the file still written
}


class GatewayDown(RuntimeError):
    """The breaker tripped: several channels in a row failed every try. Stop the run; try later."""


class IncompleteWindow(RuntimeError):
    """More channels than max-failed failed in one window; no file was written."""


def settings(config):
    """DEFAULTS overridden by the config's `epics:` section (a dict, or None)."""
    merged = dict(DEFAULTS)
    merged.update({k: v for k, v in (config or {}).items() if k in DEFAULTS})
    unknown = sorted(set(config or {}) - set(DEFAULTS))
    if unknown:
        logger.warning('Unknown epics settings ignored: %s', ', '.join(unknown))
    return merged


def read_requests(device_file):
    """Requests from a list file: one DRF per line; blank lines and lines starting with # are skipped."""
    with open(device_file, encoding='utf8') as handle:
        return [line.strip() for line in handle if line.strip() and not line.lstrip().startswith('#')]


def default_client():
    """An anonymous py-gql-acsys client. Imported here, so only an EPICS run needs the package."""
    from py_gql_acsys import Acsys  # noqa: PLC0415 (lazy on purpose)
    return Acsys()


def _epoch(moment):
    return moment.timestamp() if hasattr(moment, 'timestamp') else float(moment)


def read_one(client, request, start, end, timeout):
    """(points, statuses) for one request: points as (seconds, value), statuses as ints from status replies.

    Raises TimeoutError when the request runs past `timeout` seconds, and whatever the client raises for a
    transport failure."""
    points, statuses = [], []
    sub = client.subscribe(request, start, end)
    fired = threading.Event()

    def stop():
        fired.set()
        sub.close()  # ends the stream; the next read raises or stops

    timer = threading.Timer(timeout, stop)
    timer.daemon = True
    timer.start()
    try:
        with sub:
            for reply in sub:
                for point in reply.data:
                    result = point.result
                    value = getattr(result, 'scalar_value', None)
                    if value is not None:
                        points.append((float(point.timestamp), float(value)))
                    elif getattr(result, 'status', None) is not None:
                        statuses.append(int(result.status))
                if fired.is_set():
                    break
    except Exception:
        if fired.is_set():
            raise TimeoutError(f'{request}: no end of stream within {timeout:g} s') from None
        raise
    finally:
        timer.cancel()
    if fired.is_set():
        raise TimeoutError(f'{request}: no end of stream within {timeout:g} s')
    return points, statuses


def table_of(results):
    """The long table (device, Timestamps in microseconds, Data) from {request: [(seconds, value), ...]}."""
    frames = [pd.DataFrame({'device': request,
                            'Timestamps': [round(t * 1e6) for t, _ in points],
                            'Data': [v for _, v in points]})
              for request, points in results.items() if points]
    if not frames:
        return pd.DataFrame({'device': pd.Series(dtype=str), 'Timestamps': pd.Series(dtype='int64'),
                             'Data': pd.Series(dtype=float)})
    table = pd.concat(frames, ignore_index=True).astype({'Timestamps': 'int64', 'Data': float})
    return table.drop_duplicates(['device', 'Timestamps']).sort_values(['device', 'Timestamps'],
                                                                       kind='stable', ignore_index=True)


def write_parquet(table, output_file, failed, statuses):
    arrow = pa.Table.from_pandas(table, preserve_index=False)
    meta = dict(arrow.schema.metadata or {})
    meta[b'datalogger_to_ml.source'] = b'epics'
    meta[b'datalogger_to_ml.failed_requests'] = json.dumps(failed).encode()
    meta[b'datalogger_to_ml.status_replies'] = json.dumps(statuses).encode()
    pq.write_table(arrow.replace_schema_metadata(meta), output_file)


def get_data(start_date, end_date, device_file, output_file, config=None, client_factory=None, sleep=time.sleep):
    """Read every request in device_file for [start_date, end_date) and write the long Parquet table.

    Returns a summary dict (read, failed, status_replies, points). Raises GatewayDown or IncompleteWindow
    without writing a file (see the module docstring)."""
    cfg = settings(config)
    requests = read_requests(device_file)
    start, end = _epoch(start_date), _epoch(end_date)
    results, failed, statuses = {}, [], {}
    in_a_row = 0
    client = (client_factory or default_client)()
    try:
        for n, request in enumerate(requests):
            if n and cfg['request-pause']:
                sleep(cfg['request-pause'])
            for attempt in range(int(cfg['retries'])):
                try:
                    points, status = read_one(client, request, start, end, float(cfg['request-timeout']))
                except Exception as error:  # noqa: BLE001 - any transport failure counts the same
                    logger.warning('%s: try %s of %s failed: %s: %s', request, attempt + 1, cfg['retries'],
                                   type(error).__name__, error)
                    if attempt + 1 < int(cfg['retries']):
                        sleep(float(cfg['retry-pause']) * (attempt + 1))
                    continue
                results[request] = points
                if status:
                    statuses[request] = sorted(set(status))
                in_a_row = 0
                break
            else:
                failed.append(request)
                in_a_row += 1
                if in_a_row >= int(cfg['breaker']):
                    raise GatewayDown(f'{in_a_row} channels in a row failed every try (last {request}); '
                                      'gateway taken as down, no file written')
    finally:
        close = getattr(client, 'close', None)
        if close:
            try:
                close()
            except Exception:  # noqa: BLE001
                logger.debug('Closing the client failed', exc_info=True)
    if len(failed) > int(cfg['max-failed']):
        raise IncompleteWindow(f'{len(failed)} of {len(requests)} channels failed (max-failed '
                               f'{cfg["max-failed"]}); no file written. First: {failed[:5]}')
    status_only = [r for r, points in results.items() if not points and r in statuses]
    if results and not any(results.values()):
        raise IncompleteWindow(f'no channel answered with any point ({len(status_only)} of {len(requests)} answered '
                               f'only with a status, e.g. {statuses.get(status_only[0]) if status_only else None}); '
                               'archive taken as broken, no file written')
    for request in status_only:
        logger.warning('%s answered only with status %s and no points: renamed, retired, or mistyped? Check the '
                       'request list.', request, statuses[request])
    if failed:
        logger.warning('%s of %s channels failed and are missing from %s: %s', len(failed), len(requests),
                       output_file, failed)
    if statuses:
        logger.info('%s channels answered with a status: %s', len(statuses), statuses)
    table = table_of(results)
    write_parquet(table, output_file, failed, statuses)
    summary = {'read': len(results), 'failed': failed, 'status_replies': statuses, 'points': len(table)}
    logger.info('EPICS %s to %s: %s channels read, %s failed, %s points', start_date, end_date,
                summary['read'], len(failed), summary['points'])
    return summary
