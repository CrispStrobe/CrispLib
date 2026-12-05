#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the shared calendar cases through Cowgol Cgen and direct EM bindings."""
from calendar_vectors import calendar_cases
from cowgol_replay import Module, ROOT, replay

if __name__ == '__main__':
    probes = [f'Probe({y}, {m}, {d});' for y, m, d in calendar_cases()]
    probes.append('print("calendar OK"); print_nl();')
    replay(Module('crisp.calendar', ROOT / 'c/core/calendar.c', ROOT / 'tests/calendar-cowgol/calendar.cow',
                  'crisp/calendar.h', 'cl_calendar_days', b'calendar OK\n', '\n'.join(probes)), __file__)
