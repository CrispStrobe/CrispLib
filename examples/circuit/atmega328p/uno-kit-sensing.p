(* SPDX-License-Identifier: MIT *)
program uno_kit_sensing;
var status, ignored: integer;
function ClDht11Begin(pin: integer): integer; extern;
function ClDht11Read: integer; extern;
function ClDht11Temperature: integer; extern;
function ClDht11Humidity: integer; extern;
function ClHcsr04Begin(trig, echo: integer): integer; extern;
function ClHcsr04Millimeters: integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClDht11Begin(7);
  if status = 0 then status := ClHcsr04Begin(2, 3);
  if status <> 0 then begin
    ignored := ClKitPrint(status);
    ignored := ClKitPut(10)
  end else begin
    while true do begin
      ignored := ClKitWait(2100);
      status := ClDht11Read;
      ignored := ClKitPut(84);
      ignored := ClKitPut(32);
      if status = 0 then begin
        ignored := ClKitPrint(ClDht11Temperature);
        ignored := ClKitPut(47);
        ignored := ClKitPrint(ClDht11Humidity)
      end else ignored := ClKitPrint(status);
      ignored := ClKitPut(10);
      ignored := ClKitPut(68);
      ignored := ClKitPut(32);
      ignored := ClKitPrint(ClHcsr04Millimeters);
      ignored := ClKitPut(10)
    end
  end
end.
