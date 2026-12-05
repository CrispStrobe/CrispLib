#
{ SPDX-License-Identifier: MIT }
program domain(output);
var seed, expected: integer; ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "prng.p.inc"
#else
{ Use the C provider through the generated external declaration. }
#include "prng-external.p.inc"
#endif
begin
  ok := true;
  { Scanning seeds in order lets an addition-only oracle stay in 16 bits. }
  expected := 0;
  for seed := 1 to 30268 do
  begin
    if expected >= 30098 then expected := expected - 30098
    else expected := expected + 171;
    if clprngnext(seed) <> expected then ok := false
  end;
  seed := -32767;
  seed := seed - 1;
  while seed <= 0 do
  begin
    if clprngnext(seed) <> 0 then ok := false;
    seed := seed + 1
  end;
  seed := 30269;
  while seed < 32767 do
  begin
    if clprngnext(seed) <> 0 then ok := false;
    seed := seed + 1
  end;
  if clprngnext(32767) <> 0 then ok := false;
  if ok then writeln('PRNG DOMAIN OK') else writeln('PRNG DOMAIN FAILED')
end.
