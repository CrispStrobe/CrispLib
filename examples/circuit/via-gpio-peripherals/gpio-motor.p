{ SPDX-License-Identifier: MIT }
program GpioMotor(output);
var state, level, motor: integer;
function crisp_w65c22_circuit_init: integer; extern;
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
procedure Check(actual, expected: integer);
begin
  if actual <> expected then begin
    if motor >= 0 then level := ClMotorCoast(motor);
    writeln('VIA ERROR');
    halt
  end
end;

begin
  motor := -1;
  state := 1;
  Check(crisp_w65c22_circuit_init, 0);
  Check(ClGpioInput(13), 0);
  Check(ClGpioOutput(11), 0);
  Check(ClGpioOutput(12), 0);
  motor := ClMotorBegin(10, 9, 8);
  if motor < 0 then Check(motor, 0);
  Check(ClGpioWrite(11, 1), 0);
  Check(ClDelayMs(20), 0);
  Check(ClGpioWrite(11, 0), 0);

  writeln('PRESS');
  Check(ClGpioWrite(12, 1), 0);
  repeat
    Check(ClDelayMs(20), 0);
    state := ClButtonDebounce(state, ClGpioRead(13), 3);
    if state < 0 then Check(state, 0)
  until state = 0;
  writeln('RELEASE');
  Check(ClGpioWrite(12, 0), 0);
  repeat
    Check(ClDelayMs(20), 0);
    state := ClButtonDebounce(state, ClGpioRead(13), 3);
    if state < 0 then Check(state, 0)
  until state = 1;
  Check(ClLedPulse(11, 25, 80, 3), 0);
  Check(ClLedPulse(11, 0, 20, 1), 0);
  Check(ClLedPulse(11, 100, 20, 2), 0);
  Check(ClMotorForward(motor), 0);
  Check(ClDelayMs(200), 0);
  Check(ClMotorCoast(motor), 0);
  Check(ClDelayMs(20), 0);
  Check(ClMotorReverse(motor), 0);
  Check(ClDelayMs(220), 0);
  Check(ClMotorBrake(motor), 0);
  Check(ClDelayMs(80), 0);
  Check(ClMotorCoast(motor), 0);
  writeln('VIA OK')
end.
