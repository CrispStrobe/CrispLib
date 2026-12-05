# SPDX-License-Identifier: MIT
import csv


def vector_program(work, editor):
    """Run each published vector through the byte and bounded-block entry points."""
    program = [editor[:editor.index('procedure printCrc')], """procedure checkVectors;
var hi, lo, blockHi, blockLo, status, count, errors: integer; bytes: clcrcdata;
  procedure flush;
  begin
    status := -1;
    clcrcblock(blockHi, blockLo, bytes, count, status);
    if status <> 0 then errors := errors + 1;
    count := 0
  end;
  procedure feed(octet: integer);
  begin
    status := -1;
    clcrcstep(hi, lo, octet, status);
    if status <> 0 then errors := errors + 1;
    count := count + 1;
    bytes[count] := chr(octet);
    if count = 16 then flush
  end;
begin"""]
    expected = []
    with (work / 'tests/vectors/crc16.tsv').open() as data:
        for row in csv.DictReader(data, delimiter='\t'):
            seed = int(row['seed_hex'], 16)
            octets = bytes.fromhex(row['input_hex'])
            program.extend([f'  hi := {seed >> 8}; lo := {seed & 255};',
                            '  blockHi := hi; blockLo := lo; errors := 0; count := 0;'])
            program.extend(f'  feed({octet});' for octet in octets)
            if not octets or len(octets) % 16:
                program.append('  flush;')
            program.append("  writeln(hi * 256 + lo:1, ' ', blockHi * 256 + blockLo:1, ' ', errors:1);")
            crc = int(row['expected_hex'], 16)
            expected.append(f'{crc} {crc} 0\n')
    return '\n'.join([*program, 'end;', 'begin checkVectors end.', '']), ''.join(expected)
