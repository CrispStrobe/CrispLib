{ SPDX-License-Identifier: MIT }
function clq8mul(a, b: integer): integer;
const floor16 = -32767 - 1;
var ah, al, bh, bl, highproduct, fraction, limit, total: integer;
    negative: boolean;

{ total is the negative magnitude, so -32768 is representable. }
procedure subtractpart(part: integer);
begin
  if total < limit + part then total := limit
  else total := total - part
end;

function minproduct(other: integer): integer;
begin
  if other >= 256 then minproduct := floor16
  else if other <= -256 then minproduct := 32767
  else minproduct := -128 * other
end;

begin
  if (a < floor16) or (a > 32767) or (b < floor16) or (b > 32767) then
    clq8mul := 0
  else if a = floor16 then clq8mul := minproduct(b)
  else if b = floor16 then clq8mul := minproduct(a)
  else begin
    negative := (a < 0) <> (b < 0);
    if a < 0 then a := -a;
    if b < 0 then b := -b;
    ah := a div 256; al := a mod 256;
    bh := b div 256; bl := b mod 256;
    if negative then limit := floor16 else limit := -32767;
    highproduct := ah * bh;
    if highproduct >= 128 then total := limit
    else begin
      total := -(highproduct * 256);
      subtractpart(ah * bl);
      subtractpart(bh * al);
      { floor((al*bl + 128)/256), keeping both products within 3825. }
      fraction := ((al * (bl mod 16)) div 16 + al * (bl div 16) + 8) div 16;
      subtractpart(fraction)
    end;
    if negative then clq8mul := total else clq8mul := -total
  end
end;
