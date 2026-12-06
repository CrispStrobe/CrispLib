#
{ SPDX-License-Identifier: MIT }
program domain(output);
var value, root, nextsquare: integer;
    ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "isqrt.p.inc"
#else
{ Use the linked C provider through the generated ACK declaration. }
#include "isqrt-external.p.inc"
#endif
begin
  ok := true;
  value := 0; root := 0; nextsquare := 1;
  repeat
    if value = nextsquare then
    begin
      root := root + 1;
      { Guard the first square above maxint on a 16-bit machine. }
      if root < 181 then nextsquare := nextsquare + 2 * root + 1
    end;
    if clisqrt(value) <> root then ok := false;
    value := value + 1
  until value = 32767;
  if clisqrt(value) <> 181 then ok := false;
  if ok then writeln('DOMAIN OK') else writeln('DOMAIN FAILED')
end.
