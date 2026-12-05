#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the shared calendar cases through Cowgol Cgen and direct EM bindings."""
from calendar_vectors import calendar_cases, date_cases
from cowgol_replay import CombinedFixture, Module, ROOT, replay

if __name__ == '__main__':
    probes = [f'Probe({y}, {m}, {d});' for y, m, d in calendar_cases()]
    probes.extend(f'DateProbe({y}, {m}, {d}, {valid});' for y, m, d, valid in date_cases())
    probes.append('print("calendar OK"); print_nl();')
    composed = CombinedFixture(ROOT / 'tests/calendar-cowgol/combined.cow', b'combined OK\n',
                               ((ROOT / 'c/core/prng.c', 'crisp/prng.h'),))
    replay(Module('crisp.calendar', ROOT / 'c/core/calendar.c', ROOT / 'tests/calendar-cowgol/calendar.cow',
                  'crisp/calendar.h', 'cl_date_valid', b'calendar OK\n', '\n'.join(probes)), __file__, combined=composed)
