# SPDX-License-Identifier: MIT
"""Read the fixed-block language fixtures' shared byte-decoding vectors."""
import csv
from pathlib import Path


def vectors(filename='hex.tsv'):
    path = Path(__file__).resolve().parents[1] / 'tests/vectors' / filename
    with path.open(newline='') as stream:
        rows = [(bytes.fromhex(row['source_hex']), int(row['capacity']),
                 int(row['status']), bytes.fromhex(row['output_hex']))
                for row in csv.DictReader(stream, delimiter='\t')]
    if not rows or any(len(src) > 16 or not 0 <= cap <= 16 or len(out) > cap or
                       status and out for src, cap, status, out in rows):
        raise ValueError('invalid or unrepresentable 16-octet fixture vector')
    return rows


def prepare_ack_sources(work, fixtures, cases):
    """Generate equivalent fixed-block probes for each of the three ACK languages."""
    for ext, start, marker in [('p', 1, '{ SHARED CASES }'), ('mod', 0, '(* SHARED CASES *)')]:
        lines = []
        for source, capacity, status, expected in cases:
            for name, data in [('src', source), ('wanted', expected)]:
                lines.extend(f'{name}[{i}] := CHR({v});' for i, v in enumerate(data, start))
            lines.append(f'Probe({len(source)}, {capacity}, {status}, {len(expected)});')
        template = (fixtures / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing shared vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, '\n'.join(lines)))

    lines = []
    for source, capacity, status, expected in cases:
        for name, data in [('A%', source), ('E%', expected)]:
            lines.extend(f'{name}({i})={v}' for i, v in enumerate(data))
        lines.extend([f'N%={len(source)}', f'C%={capacity}', f'ST%={status}', f'CT%={len(expected)}',
                      'GOSUB 5000'])
    lines.append('RETURN')
    numbered = ''.join(f'{10000+i} {line}\n' for i, line in enumerate(lines))
    template = (fixtures / 'check.bas').read_text()
    (work / 'check.bas').write_text(template + '6000 RETURN\n' + numbered)
    wide = '6000 A%(0)=32767\n6005 A%(0)=A%(0)+A%(0)+50\n6010 GOSUB 5000\n6020 RETURN\n'
    (work / 'wide.bas').write_text(template + wide + numbered)
    return len(cases)
