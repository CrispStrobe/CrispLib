(* SPDX-License-Identifier: MIT *)
program uno_kit_calibration;
var light, water, status, ignored: integer;
function ClAnalogBegin: integer; extern;
function ClAnalogRead(channel: integer): integer; extern;
function ClLightCalibrate(adc0, lux0, adc1, lux1, adc2, lux2: integer): integer; extern;
function ClLightLux(raw: integer): integer; extern;
function ClWaterCalibrate(adc0, mm0, adc1, mm1, adc2, mm2: integer): integer; extern;
function ClWaterDepth(raw: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;

procedure pair(first, second: integer);
begin
  ignored := ClKitPrint(first);
  ignored := ClKitPut(32);
  ignored := ClKitPrint(second);
  ignored := ClKitPut(10)
end;

begin
  (* Replace the example ADC and reference pairs with your own readings. *)
  status := ClAnalogBegin;
  if status = 0 then status := ClLightCalibrate(100, 0, 300, 100, 700, 1100);
  if status = 0 then status := ClWaterCalibrate(80, 0, 210, 20, 440, 40);
  while status = 0 do begin
    light := ClAnalogRead(0);
    water := ClAnalogRead(1);
    if (light >= 0) and (water >= 0) then begin
      pair(light, water);
      pair(ClLightLux(light), ClWaterDepth(water));
      status := ClKitWait(500)
    end else status := -1
  end;
  pair(-1, status)
end.
