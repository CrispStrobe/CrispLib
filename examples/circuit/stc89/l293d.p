program MotorDemo(output);
{ SPDX-License-Identifier: MIT }
function ClDelayMs(milliseconds: integer): integer; extern;
function ClMotorBegin(enable, input1, input2: integer): integer; extern;
function ClMotorForward(motor: integer): integer; extern;
function ClMotorReverse(motor: integer): integer; extern;
function ClMotorBrake(motor: integer): integer; extern;
function ClMotorCoast(motor: integer): integer; extern;
var motor, status, released: integer;

begin
  motor := ClMotorBegin(6, 4, 5);
  status := motor;
  if motor >= 0 then
  begin
    status := ClDelayMs(40);
    if status = 0 then status := ClMotorForward(motor);
    if status = 0 then status := ClDelayMs(250);
    if status = 0 then status := ClMotorCoast(motor);
    if status = 0 then status := ClDelayMs(160);
    if status = 0 then status := ClMotorReverse(motor);
    if status = 0 then status := ClDelayMs(260);
    if status = 0 then status := ClMotorBrake(motor);
    if status = 0 then status := ClDelayMs(120);
    released := ClMotorCoast(motor);
    if status = 0 then status := released
  end;
  if status = 0 then writeln('MOTOR OK') else writeln('MOTOR ERROR ', status:1)
end.
