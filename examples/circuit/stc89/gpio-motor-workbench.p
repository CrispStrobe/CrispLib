{ SPDX-License-Identifier: MIT }
program GpioMotor(output);
label 900, 910;
var state, released, motor: integer;
function ClGpioInputPullup(a: integer): integer; extern;
function ClGpioOutput(a: integer): integer; extern;
function ClMotorBegin(a, b, c: integer): integer; extern;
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
  if ClGpioInputPullup(0) <> 0 then goto 900;
  if ClGpioOutput(7) <> 0 then goto 900;
  motor := ClMotorBegin(6, 4, 5);
  if motor < 0 then goto 900;

  writeln('PRESS');
  repeat
    if ClDelayMs(20) <> 0 then goto 900;
    state := ClButtonDebounce(state, ClGpioRead(0), 3);
    if state < 0 then goto 900
  until state = 0;
  writeln('RELEASE');
  repeat
    if ClDelayMs(20) <> 0 then goto 900;
    state := ClButtonDebounce(state, ClGpioRead(0), 3);
    if state < 0 then goto 900
  until state = 1;
  if ClLedPulse(7, 25, 40, 3) <> 0 then goto 900;
  if ClMotorForward(motor) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClMotorCoast(motor) <> 0 then goto 900;
  if ClDelayMs(20) <> 0 then goto 900;
  if ClMotorReverse(motor) <> 0 then goto 900;
  if ClDelayMs(110) <> 0 then goto 900;
  if ClMotorBrake(motor) <> 0 then goto 900;
  if ClDelayMs(40) <> 0 then goto 900;
  if ClMotorCoast(motor) <> 0 then goto 900;
  writeln('GPIO OK');
  goto 910;
900: if motor >= 0 then released := ClMotorCoast(motor);
  writeln('GPIO ERROR');
910:
end.
