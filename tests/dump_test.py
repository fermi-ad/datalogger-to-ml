#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import sys

import pandas as pd
import pytest

from datalogger_to_ml.__main__ import main


@pytest.mark.parametrize('style', ['positional', 'flags'])
def test_dump_takes_files_either_way(tmp_path, monkeypatch, style):
    h5, out = tmp_path / 'in.h5', tmp_path / 'out.txt'
    pd.DataFrame({'data': [1.0, 2.0]}).to_hdf(h5, key='M_OUTTMP')
    files = [str(h5), str(out)] if style == 'positional' else ['-i', str(h5), '-o', str(out)]
    monkeypatch.setattr(sys, 'argv', ['datalogger-to-ml', 'dump', *files])
    main()
    assert 'M_OUTTMP' in out.read_text()
