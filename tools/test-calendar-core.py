#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check month lengths and date validation against Python's Gregorian calendar on the whole domain."""
import calendar
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import ROOT, success
from calendar_vectors import date_cases

source = ROOT / 'c/core/calendar.c'
fixture = ROOT / 'tests/calendar-c/check.c'
rows = (ROOT / 'tests/vectors/calendar.tsv').read_text().splitlines()[1:]
rows.extend(f'{year} {month} {calendar.monthrange(year, month)[1]}'
            for year in range(1, 10000) for month in range(1, 13))
rows.extend(('65535 1 0', '1 65535 0', '-65535 2 0', '65537 2 0', '1 65537 0'))
with tempfile.TemporaryDirectory() as directory:
    program = Path(directory) / 'check'
    subprocess.run([os.environ.get('CC', 'cc'), '-std=c89', '-pedantic-errors', '-Wall',
                    '-Wextra', '-Werror', '-I', ROOT / 'include', fixture, source, '-o',
                    program], check=True)
    dates = [' '.join(map(str, row)) for row in date_cases()]
    subprocess.run([program, '--dates'], input='\n'.join(dates) + '\n', text=True, check=True)
    subprocess.run([program], input='\n'.join(rows) + '\n', text=True, check=True)
    subprocess.run([os.environ.get('CC', 'cc'), '-std=c89', '-pedantic-errors', '-I',
                    ROOT / 'include', fixture.with_name('combined.c'), source,
                    ROOT / 'c/core/prng.c', '-o', program], check=True)
    subprocess.run([program], check=True)
print('Checked month lengths and days 0..32 for all 119,988 months, plus invalid-input controls')
success('crisp.calendar', 'c', source, fixture, __file__)
