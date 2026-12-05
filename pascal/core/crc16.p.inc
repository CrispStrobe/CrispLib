{ SPDX-License-Identifier: MIT }
procedure clcrcstep(var hi, lo: integer; octet: integer; var status: integer);
var bit, carry, feedback: integer;
begin
  if (hi < 0) or (hi > 255) or (lo < 0) or (lo > 255) or
     (octet < 0) or (octet > 255) then
    status := 1
  else
  begin
    for bit := 1 to 8 do
    begin
      feedback := (hi div 128 + octet div 128) mod 2;
      carry := lo div 128;
      hi := (hi mod 128) * 2 + carry;
      lo := (lo mod 128) * 2;
      if feedback = 1 then
      begin
        { Toggle the x^12, x^5 and constant coefficients of 0x1021. }
        if (hi div 16) mod 2 = 0 then hi := hi + 16 else hi := hi - 16;
        if (lo div 32) mod 2 = 0 then lo := lo + 32 else lo := lo - 32;
        lo := lo + 1
      end;
      octet := (octet mod 128) * 2
    end;
    status := 0
  end
end;

procedure clcrcblock(var hi, lo: integer; var bytes: clcrcdata;
                     length: integer; var status: integer);
var i: integer;
begin
  if (hi < 0) or (hi > 255) or (lo < 0) or (lo > 255) or
     (length < 0) or (length > 16) then
    status := 1
  else
  begin
    status := 0;
    for i := 1 to length do clcrcstep(hi, lo, ord(bytes[i]), status)
  end
end;
