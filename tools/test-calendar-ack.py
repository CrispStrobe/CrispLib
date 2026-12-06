#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the standalone and C-backed Gregorian month length and date validation on each ACK machine."""
from ack_array_replay import Module, ROOT, replay
from calendar_vectors import calendar_cases, date_cases

fixtures = ROOT / 'tests/calendar-ack'


def prepare(work):
    cases = calendar_cases()
    dates = date_cases()
    probes = [f'Probe({y}, {m}, {d});' for y, m, d in cases]
    probes.extend(f'DateProbe({y}, {m}, {d}, {valid});' for y, m, d, valid in dates)
    for ext, marker in [('p', '{ SHARED CASES }'), ('mod', '(* SHARED CASES *)')]:
        template = (fixtures / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, '\n'.join(probes)))
    statements = []
    for year, month, expected in cases:
        statements.extend([f'Y% = {year}', f'M% = {month}', 'CALL clbmonthdays(Y%,M%,D%)',
                           f'IF D% <> {expected} THEN 900'])
    for year, month, day, expected in dates:
        statements.extend([f'Y% = {year}', f'M% = {month}', f'D% = {day}',
                           'CALL clbdatevalid(Y%,M%,D%,V%)', f'IF V% <> {expected} THEN 900'])
    statements.append('RETURN')
    vectors = '\n'.join(f'{10000 + i} {s}' for i, s in enumerate(statements))
    template = (fixtures / 'check.bas').read_text()
    for file, extra in [('check.bas', '6000 RETURN'), ('wide.bas',
            '6000 Y% = 32767\n6005 Y% = Y% + Y% + 3\n6010 M% = 2\n6020 CALL clbmonthdays(Y%,M%,D%)\n'
            '6030 IF D% <> 0 THEN 900\n6031 D% = Y%\n6032 Y% = 2000\n'
            '6033 CALL clbdatevalid(Y%,M%,D%,V%)\n6034 IF V% <> 0 THEN 900\n6040 RETURN')]:
        (work / file).write_text(template + extra + '\n' + vectors + '\n')
    return len(cases) + len(dates)


if __name__ == '__main__':
    replay(Module('crisp.calendar', ROOT / 'c/core/calendar.c', fixtures, 'CrispCalendar.def',
                  'calendar_adapter.c', 'calendar_adapter.c', b'cl_date_valid',
                  b'cl_date_valid', b'CALENDAR OK'), prepare, __file__)
