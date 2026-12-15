{ SPDX-License-Identifier: MIT }
program GpioMotor(output);
label 900, 910;
var state, released, motor: integer;
procedure ClReport(status: integer); extern;
procedure ClStep(phase: integer); extern;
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
  if ClGpioInput(2) <> 0 then goto 900;
  if ClGpioOutput(7) <> 0 then goto 900;
  if ClGpioOutput(3) <> 0 then goto 900;
  motor := ClMotorBegin(9, 4, 5);
  if motor < 0 then goto 900;
  if ClGpioWrite(7, 1) <> 0 then goto 900;
  if ClDelayMs(20) <> 0 then goto 900;
  if ClGpioWrite(7, 0) <> 0 then goto 900;

  ClStep(1);
  if ClGpioWrite(3, 1) <> 0 then goto 900;
  repeat
    if ClDelayMs(20) <> 0 then goto 900;
    state := ClButtonDebounce(state, ClGpioRead(2), 3);
    if state < 0 then goto 900
  until state = 0;
  ClStep(2);
  if ClGpioWrite(3, 0) <> 0 then goto 900;
  repeat
    if ClDelayMs(20) <> 0 then goto 900;
    state := ClButtonDebounce(state, ClGpioRead(2), 3);
    if state < 0 then goto 900
  until state = 1;
  if ClLedPulse(7, 25, 80, 3) <> 0 then goto 900;
  if ClLedPulse(7, 0, 20, 1) <> 0 then goto 900;
  if ClLedPulse(7, 100, 20, 2) <> 0 then goto 900;
  if ClMotorForward(motor) <> 0 then goto 900;
  if ClDelayMs(200) <> 0 then goto 900;
  if ClMotorCoast(motor) <> 0 then goto 900;
  if ClDelayMs(20) <> 0 then goto 900;
  if ClMotorReverse(motor) <> 0 then goto 900;
  if ClDelayMs(220) <> 0 then goto 900;
  if ClMotorBrake(motor) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClMotorCoast(motor) <> 0 then goto 900;
  ClReport(0);
  goto 910;
900: if motor >= 0 then released := ClMotorCoast(motor);
  ClReport(1);
910:
end.
