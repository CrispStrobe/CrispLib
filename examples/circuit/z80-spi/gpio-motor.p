{ SPDX-License-Identifier: MIT }
program GpioMotor(output);
label 900, 910;
var state, released, motor: integer;
function ClGpioInput(a: integer): integer; extern;
function ClGpioOutput(a: integer): integer; extern;
function ClMotorBegin(a, b, c: integer): integer; extern;
function ClGpioWrite(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
function ClGpioRead(a: integer): integer; extern;
function ClButtonDebounce(a, b, c: integer): integer; extern;
function ClLedPulse(a, b, c, d: integer): integer; extern;
function ClMotorForward(a: integer): integer; extern;
function ClMotorCoast(a: integer): integer; extern;
function ClMotorReverse(a: integer): integer; extern;
function ClMotorBrake(a: integer): integer; extern;
begin
  motor := -1;
  state := 1;
  if ClGpioInput(13) <> 0 then goto 900;
  if ClGpioOutput(11) <> 0 then goto 900;
  motor := ClMotorBegin(2, 1, 0);
  if motor < 0 then goto 900;
  if ClGpioWrite(11, 1) <> 0 then goto 900;
  if ClDelayMs(20) <> 0 then goto 900;
  if ClGpioWrite(11, 0) <> 0 then goto 900;

  writeln('PRESS');
  repeat
    if ClDelayMs(20) <> 0 then goto 900;
    state := ClButtonDebounce(state, ClGpioRead(13), 3);
    if state < 0 then goto 900
  until state = 0;
  writeln('RELEASE');
  repeat
    if ClDelayMs(20) <> 0 then goto 900;
    state := ClButtonDebounce(state, ClGpioRead(13), 3);
    if state < 0 then goto 900
  until state = 1;
  if ClLedPulse(11, 25, 20, 3) <> 0 then goto 900;
  if ClLedPulse(11, 0, 20, 1) <> 0 then goto 900;
  if ClLedPulse(11, 100, 20, 2) <> 0 then goto 900;
  if ClMotorForward(motor) <> 0 then goto 900;
  if ClDelayMs(70) <> 0 then goto 900;
  if ClMotorCoast(motor) <> 0 then goto 900;
  if ClDelayMs(20) <> 0 then goto 900;
  if ClMotorReverse(motor) <> 0 then goto 900;
  if ClDelayMs(75) <> 0 then goto 900;
  if ClMotorBrake(motor) <> 0 then goto 900;
  if ClDelayMs(25) <> 0 then goto 900;
  if ClMotorCoast(motor) <> 0 then goto 900;
  writeln('GPIO OK');
  goto 910;
900: if motor >= 0 then released := ClMotorCoast(motor);
  writeln('GPIO ERROR');
910:
end.
