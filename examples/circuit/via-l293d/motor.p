(* SPDX-License-Identifier: MIT *)
program motor_demo(output);
var motor, released: integer;
function crisp_l293d_begin(enable, input1, input2: integer): integer; extern;
function crisp_l293d_forward(motor: integer): integer; extern;
function crisp_l293d_reverse(motor: integer): integer; extern;
function crisp_l293d_coast(motor: integer): integer; extern;
function crisp_l293d_brake(motor: integer): integer; extern;
function crisp_w65c22_circuit_init: integer; extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;

procedure check(status: integer);
begin
  if status <> 0 then
    begin
      if motor >= 0 then begin        released := crisp_l293d_coast(motor);        if released <> 0 then writeln('MOTOR RELEASE ERROR')      end;
      writeln('MOTOR ERROR');
      halt
    end
end;

procedure wait_ms(duration: integer);
begin
  check(clcircuit(4, duration, 0, 0, 0))
end;

begin
  motor := -1;
  check(crisp_w65c22_circuit_init);
  motor := crisp_l293d_begin(10, 9, 8);
  if motor < 0 then check(motor);
  wait_ms(40);
  check(crisp_l293d_forward(motor));
  wait_ms(250);
  check(crisp_l293d_coast(motor));
  wait_ms(160);
  check(crisp_l293d_reverse(motor));
  wait_ms(260);
  check(crisp_l293d_brake(motor));
  wait_ms(120);
  check(crisp_l293d_coast(motor));
  writeln('MOTOR OK')
end.
