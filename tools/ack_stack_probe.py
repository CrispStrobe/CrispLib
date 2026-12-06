#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Measure the whole C application's stack on native EM and the CP/M emulator."""
import os
from pathlib import Path
import re
import subprocess
import tempfile

from ack_array_replay import ROOT, arguments


def em_limit(runner, directory, expected):
    def passes(limit):
        result = subprocess.run([runner, '-s' + str(limit), 'program'], cwd=directory,
                                capture_output=True, timeout=20, env={})
        if result.returncode == 0 and result.stdout == expected and not result.stderr:
            return True
        if result.returncode == 1 and b'trap "Stack overflow"' in result.stderr:
            return False
        raise ValueError(f'unexpected EM probe result: {result}')

    low, high = 1, 4096
    if passes(low) or not passes(high):
        raise ValueError('the test application falls outside the EM stack probe bounds')
    while high - low > 1:
        mid = (low + high) // 2
        if passes(mid):
            high = mid
        else:
            low = mid
    return high


def cpm_depth(runner, directory, expected):
    normal = subprocess.run([runner, 'program'], cwd=directory, capture_output=True,
                            check=True, timeout=20)
    if normal.stdout != expected.replace(b'\n', b'\r\n') or normal.stderr:
        raise ValueError(f'unexpected CP/M program result: {normal}')
    trace = subprocess.run([runner, '-d', 'program'], cwd=directory, input=b'tracing 1\ng\n',
                           capture_output=True, check=True, timeout=30)
    # The SDK startup clears BSS, saves the CCP stack and executes LXI SP to set
    # the application stack top. The trace logs registers before each instruction.
    start = re.search(rb'^[0-9a-f]{4} : 31 .. .. : lxi sp, 0x([0-9a-f]{4})$', trace.stdout, re.M)
    if start is None:
        raise ValueError('CP/M trace has no application stack initialization')
    top = int(start[1], 16)
    lowest = top
    samples = 0
    for row in re.finditer(rb' sp=([0-9a-f]{4}) af=', trace.stdout[start.end():]):
        sp = int(row[1], 16)
        if not 0 < sp <= top:
            break  # returned to the CCP stack
        lowest = min(lowest, sp)
        samples += 1
    if samples == 0 or lowest == top:
        raise ValueError('CP/M trace did not execute on the application stack')
    return top - lowest


def measure_stack(module, expected=b'7\n'):
    args, targets = arguments(__doc__)
    for target in targets:
        if target not in ('em22', 'em44', 'cpm'):
            raise SystemExit('select native em22, em44 or cpm for stack measurement')
        measured = []
        with tempfile.TemporaryDirectory(prefix=f'crisplib-{module}-stack-') as temp:
            directory = Path(temp)
            for called in (False, True):
                command = [args.ack / 'bin/ack', '-m' + target, '-I' + str(ROOT / 'include')]
                sources = [ROOT / f'tests/{module}-ack/workspace.c']
                if called:
                    command.append('-DWITH_' + module.upper())
                    sources.append(ROOT / f'c/core/{module}.c')
                subprocess.run([*command, '-o', 'program', *sources], cwd=directory,
                               env=os.environ | {'ACKDIR': str(args.ack)}, check=True, timeout=90)
                measured.append(cpm_depth(args.cpm_runner, directory, expected) if target == 'cpm'
                                else em_limit(args.ack / 'lib/ack/em_int', directory, expected))
        print(f'{target}: baseline {measured[0]}, called {measured[1]}, '
              f'difference {measured[1]-measured[0]} bytes')
