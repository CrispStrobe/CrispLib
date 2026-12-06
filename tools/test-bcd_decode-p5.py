#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run packed BCD in Pascal-P5 and export the same programs for the offline worker."""
from bcd_decode_vectors import cases
from catalog_evidence import ROOT
from p5_replay import replay


def programs():
    provider = (ROOT / 'pascal/core/bcd_decode.p.inc').read_text()
    header = 'program clockbyte(output);\n' + provider + '\nbegin\n'
    samples = [*cases(), (-65536, -1), (65536, -1)]
    table = ''.join(f'  writeln(CrispBCDDecode({v}):1);\n' for v, _ in samples)
    yield 'vectors', header + table + 'end.\n', ''.join(f'{n}\n' for _, n in samples)
    # Independent inverse: encode decimal 0..99 by storing its tens and units.
    oracle = '''
var decimal, packedValue, i: integer;
    expected: array [0..255] of integer;
begin
  for i := 0 to 255 do expected[i] := -1;
  for decimal := 0 to 99 do
  begin
    packedValue := 16 * (decimal div 10) + (decimal mod 10);
    expected[packedValue] := decimal
  end;
  for i := 0 to 255 do
    if CrispBCDDecode(i) <> expected[i] then writeln(i:1);
  writeln('OK')
end.
'''
    declarations, body = oracle.split('begin\n', 1)
    yield 'all-bytes', 'program allbytes(output);\n' + declarations + provider + '\nbegin\n' + body, 'OK\n'
    for packed, minutes in ((89, 1439), (0, 1380)):
        program = header + f'  writeln(60 * CrispBCDDecode(35) + CrispBCDDecode({packed}):1)\nend.\n'
        yield f'clock-{packed}', program, f'{minutes}\n'


if __name__ == '__main__':
    replay(programs)
