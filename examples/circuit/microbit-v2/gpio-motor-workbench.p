{ SPDX-License-Identifier: MIT }
program GpioMotor(output);
label 900, 910;
var state, released, motor: integer;
procedure ClReport(status: integer); extern;
procedure ClStep(phase: integer); extern;
function ClGpioInputPullup(a: integer): integer; extern;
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
  if ClGpioInputPullup(0) <> 0 then goto 900;
  if ClGpioOutput(1) <> 0 then goto 900;
  motor := ClMotorBegin(8, 12, 16);
  if motor < 0 then goto 900;
  if ClGpioWrite(1, 1) <> 0 then goto 900;
  if ClDelayMs(20) <> 0 then goto 900;
  if ClGpioWrite(1, 0) <> 0 then goto 900;

  ClStep(1);
  repeat
    if ClDelayMs(20) <> 0 then goto 900;
    state := ClButtonDebounce(state, ClGpioRead(0), 3);
    if state < 0 then goto 900
  until state = 0;
  ClStep(2);
  repeat
    if ClDelayMs(20) <> 0 then goto 900;
    state := ClButtonDebounce(state, ClGpioRead(0), 3);
    if state < 0 then goto 900
  until state = 1;
  if ClLedPulse(1, 25, 20, 3) <> 0 then goto 900;
  if ClLedPulse(1, 0, 20, 1) <> 0 then goto 900;
  if ClLedPulse(1, 100, 20, 2) <> 0 then goto 900;
  if ClMotorForward(motor) <> 0 then goto 900;
  if ClDelayMs(70) <> 0 then goto 900;
  if ClMotorCoast(motor) <> 0 then goto 900;
  if ClDelayMs(20) <> 0 then goto 900;
  if ClMotorReverse(motor) <> 0 then goto 900;
  if ClDelayMs(75) <> 0 then goto 900;
  if ClMotorBrake(motor) <> 0 then goto 900;
  if ClDelayMs(25) <> 0 then goto 900;
  if ClMotorCoast(motor) <> 0 then goto 900;
  ClReport(0);
  goto 910;
900: if motor >= 0 then released := ClMotorCoast(motor);
  ClReport(1);
910:
end.
