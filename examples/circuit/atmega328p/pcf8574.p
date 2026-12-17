{ SPDX-License-Identifier: MIT }
{ A 1 releases the pin for input. A 0 drives the pin low. Read back the levels at the pins. }
program Peripheral;
label 900, 999;
var latchValue, portValue: integer;
procedure I2cOk; extern;
procedure I2cError; extern;
function ClPcf8574Write(a, b, c, d: integer): integer; extern;
function ClPcf8574Read(a, b, c: integer): integer; extern;
function ClPcf8574UpdateLatch(latchValue, updateMask, highBits: integer): integer; extern;
function ClPcf8574Pin(portValue, bitIndex: integer): integer; extern;
begin
  { Keep P0 released for the grounded switch. Clear bit 2 to light the LED. }
  latchValue := ClPcf8574UpdateLatch(255, 4, 0);
  if latchValue <> 251 then goto 900;
  if ClPcf8574Write(19, 18, 32, latchValue) <> 0 then goto 900;
  portValue := ClPcf8574Read(19, 18, 32);
  if portValue <> 250 then goto 900;
  if ClPcf8574Pin(portValue, 0) <> 0 then goto 900;
  if ClPcf8574Read(19, 18, 33) <> -3 then goto 900;
  I2cOk;
  goto 999;
900: I2cError;
999:
end.
