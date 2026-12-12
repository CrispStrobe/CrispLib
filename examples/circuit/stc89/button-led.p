program ButtonLed(output);
{ SPDX-License-Identifier: MIT }
const
  Oscillator = 22118400;
  Reload = - Oscillator div 12 div 1000;
var
  LedPin: Boolean absolute P1.7;
  ButtonPin: Boolean absolute P1.0;
  pressed, previous: Boolean;
  stable: Integer;

procedure WaitTick;
begin
  TR0 := False;
  TF0 := False;
  TH0 := Hi(Reload);
  TL0 := Lo(Reload);
  TR0 := True;
  while not TF0 do ;
  TR0 := False
end;

begin
  LedPin := True;
  ButtonPin := True;
  TMOD := (TMOD and $F0) or $01;
  pressed := False;
  previous := False;
  stable := 0;
  repeat
    WaitTick;
    if (not ButtonPin) = previous then
    begin
      if stable < 5 then Inc(stable);
      if (stable = 5) and (pressed <> previous) then
      begin
        pressed := previous;
        LedPin := not pressed
      end
    end
    else
    begin
      previous := not ButtonPin;
      stable := 1
    end
  until False
end.
