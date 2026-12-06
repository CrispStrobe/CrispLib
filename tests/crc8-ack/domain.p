#
{ SPDX-License-Identifier: MIT }
program transitions(output);
var state, octet: integer;
#ifdef CRISP_PASCAL_ONLY
#include "crc8.p.inc"
#else
{ Use the linked C entry point. }
#include "crc8-external.p.inc"
#endif
begin
  for state := 0 to 255 do
    for octet := 0 to 255 do
      writeln(clcrc8(state, octet):1)
end.
