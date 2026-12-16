#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
from pathlib import Path
import isodate
from . import h5_dump
from . import nanny
from . import h5_validator
from . import catalog
from . import live
from .dpm_data.dpm_data import IMPLEMENTED_OUTPUT_FORMATS

# https://packaging.python.org/guides/single-sourcing-package-version/#single-sourcing-the-version
try:
    from importlib import metadata
except ImportError:
    # Running on pre-3.8 Python; use importlib-metadata package
    import importlib_metadata as metadata


def get_version():
    __version__ = 'v*.*.*'

    try:
        __version__ = metadata.version('datalogger-to-ml')
    except metadata.PackageNotFoundError:
        pass

    return __version__


def main():
    parser = argparse.ArgumentParser(
        argument_default=argparse.SUPPRESS,
        description='Process some integers.',
        prog='datalogger-to-ml'
    )
    parser.add_argument(
        '--version',
        action='version',
        version=f'%(prog)s {get_version()}'
    )
    parser.add_argument('-v', '--verbose', action='count', default=0)

    # sub-commands
    subparsers = parser.add_subparsers(help='sub-command help')
    nanny_parser = subparsers.add_parser(
        'nanny',
        help='Start a nanny session'
    )
    nanny_parser.set_defaults(func=nanny.get_data)
    dump_parser = subparsers.add_parser(
        'dump',
        help='Dump binary file contents to a text file'
    )
    dump_parser.set_defaults(func=h5_dump.dump)
    validate_parser = subparsers.add_parser(
        'validate',
        help='Validate output file contents'
    )
    validate_parser.set_defaults(func=h5_validator.validate)
    catalog_parser = subparsers.add_parser(
        'catalog',
        help='Index output files and per-device statistics in an SQLite catalog'
    )
    catalog_parser.set_defaults(func=catalog.build)
    live_parser = subparsers.add_parser(
        'live',
        help='Record live readings of a request list, one file per window, until stopped'
    )
    live_parser.set_defaults(func=live.run)
    live_parser.add_argument('-r', '--requests-list', type=str, help='Input file with line separated DRF requests')
    live_parser.add_argument('-l', '--list-version', type=str, help='List version for tracking list changes')
    live_parser.add_argument('-o', '--output-path', type=Path, help='Output directory for completed files')
    live_parser.add_argument(
        '--list-name',
        help='Name of the request list (lower-case letters and digits; required, here or as local.name in config.yaml)'
    )
    live_parser.add_argument(
        '--duration',
        type=str,
        help=('Length of each file\'s window, an ISO 8601 duration without the P, aligned to UTC '
              '(e.g. T1H, T1M; default: duration in config.yaml, else T1H)')
    )
    live_parser.add_argument('--dpm-host', type=str, help='DPM proxy host (default: pacsys\'s, acsys-proxy.fnal.gov)')
    live_parser.add_argument(
        '--stall',
        type=float,
        help=('Seconds without any reading before the stream is taken as stalled and subscribed again '
              '(default: live.stall in config.yaml, else 120)')
    )
    catalog_parser.add_argument(
        'catalog-path',
        nargs='?',
        type=Path,
        help='Directory of nanny output (default: output.path in config.yaml).'
    )
    catalog_parser.add_argument(
        '--db',
        type=Path,
        help='SQLite catalog file (default: catalog in config.yaml, else catalog.sqlite); keep it on local disk.'
    )

    # sub-command arguments
    nanny_parser.add_argument(
        '-r',
        '--requests-list',
        type=str,
        help='Input file with line separated DRF requests'
    )
    nanny_parser.add_argument(
        '-l',
        '--list-version',
        type=str,
        help='List version for tracking list changes'
    )
    nanny_parser.add_argument(
        '-o',
        '--output-path',
        type=Path,
        help='Output directory for completed files to be moved to'
    )
    nanny_parser.add_argument(
        '--run-once',
        action='store_true',
        help='Generate only one file before exiting.'
    )
    nanny_parser.add_argument(
        '--start-time',
        type=isodate.parse_datetime,
        help='Date and time to start data acquisition.'
    )
    nanny_parser.add_argument(
        '--recency',
        type=str,
        help=('Backfill: pull only windows that ended at least this long ago, an ISO 8601 duration '
              '(e.g. P2D), leaving the newer ones to the keep-up run (default: recency in config.yaml).')
    )
    nanny_parser.add_argument(
        '--claims',
        type=Path,
        help=('Directory of per-window claim locks, on local disk, shared by every nanny writing to the '
              'same output path (default: claims in config.yaml; none when unset).')
    )
    nanny_parser.add_argument(
        '--end-time',
        type=str,
        help=('Pull only windows that end by this time, exclusive: ISO 8601, host local time unless it ends '
              'in Z (UTC), e.g. 20261105T060000Z (default: end in config.yaml; none when unset).')
    )
    nanny_parser.add_argument(
        '--split',
        type=str,
        help=('Deliver each window as files of this length, an ISO 8601 duration dividing the window '
              '(e.g. T1H with duration 7D); Parquet only (default: split in config.yaml; none when unset).')
    )
    nanny_parser.add_argument(
        '--retry-empty',
        type=int,
        help=('Ask again this many times for a window whose reply has no rows, Parquet only (default: '
              'retry-empty in config.yaml; 2 when unset).')
    )
    nanny_parser.add_argument(
        '--retry-pause',
        type=float,
        help='Seconds before each of those tries (default: retry-pause in config.yaml; 60 when unset).'
    )
    nanny_parser.add_argument(
        '--refill-empty',
        action='store_true',
        default=None,
        help=('Treat windows whose files hold no rows as missing: pull them again and replace the empty '
              'files when the reply has data (Parquet only; default: refill-empty in config.yaml).')
    )
    nanny_parser.add_argument(
        '--pace',
        type=float,
        help=('Pause between windows, as a multiple of the last pull\'s run time: 4 rests 64 s after a '
              '16 s pull (default: pace in config.yaml; no pause when unset).')
    )
    nanny_parser.add_argument(
        '--source',
        choices=['acnet', 'epics'],
        help=('Where the request list is read from: acnet (DPM and the data loggers) or epics (the ACSys '
              'GraphQL archive; needs the pixi epics environment). Default: source in config.yaml, else acnet.')
    )
    nanny_parser.add_argument(
        '--list-name',
        help=('Name of the request list (lower-case letters and digits): its files are START-<name>-<version> '
              'and it sees only its own files and claims. Default: local.name in config.yaml; unnamed when unset.')
    )
    nanny_parser.add_argument(
        '--deadline',
        help=('Start no new window after this much run time, an ISO 8601 duration such as PT45M '
              '(default: deadline in config.yaml; none when unset).')
    )
    nanny_parser.add_argument(
        '--output-format',
        type=str,
        choices=list(IMPLEMENTED_OUTPUT_FORMATS.keys()),
        default=None,  # no default here, or it would always override output.format in config.yaml
        help='Output file format (default: output.format in config.yaml, else hdf5).'
    )
    dump_parser.add_argument(
        'input-file',
        nargs='?',
        type=Path,
        help='Binary file input of dump (or -i).'
    )
    dump_parser.add_argument(
        'output-file',
        nargs='?',
        type=Path,
        help='Text output of binary dump (or -o).'
    )
    dump_parser.add_argument(
        '-i',
        '--input-file',
        type=Path,
        help='Binary file input of dump.'
    )
    dump_parser.add_argument(
        '-o',
        '--output-file',
        type=Path,
        default=Path('dump_output.txt'),
        help='Text output of binary dump.'
    )
    validate_parser.add_argument(
        'validate-path',
        nargs='?',
        type=Path,
        default=Path('.'),
        help='Directory of nanny output.'
    )

    args = parser.parse_args()
    # Filter None values from Namespace
    # `argument_default=argparse.SUPPRESS` above doesn't work
    kw_args = {
        key: value
        for (key, value) in vars(args).items()
        if value is not None
    }
    # Pass keyword arguments to the relevant function
    args.func(**kw_args)


if __name__ == '__main__':
    main()
