{ SPDX-License-Identifier: MIT }
function clcrc8(state, octet: integer): integer;
var i, low: integer; feedback: boolean;
begin
  if (state < 0) or (state > 255) or (octet < 0) or (octet > 255) then
    clcrc8 := -1
  else begin
    for i := 1 to 8 do begin
      feedback := (state >= 128) <> (octet >= 128);
      state := 2 * (state mod 128);
      octet := 2 * (octet mod 128);
      if feedback then begin
        { Adding the polynomial over GF(2) complements the low three bits. }
        low := state mod 8;
        state := state - low + (7 - low)
      end
    end;
    clcrc8 := state
  end
end;
