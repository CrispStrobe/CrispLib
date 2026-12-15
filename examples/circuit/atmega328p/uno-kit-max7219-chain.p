(* SPDX-License-Identifier: MIT *)
program uno_kit_max7219_chain;
(* Two matrices: D11 to DIN, D13 to CLK, D10 to LOAD. Serial at 9600. *)
var status, ignored: integer;
function ClMax7219Begin(devices, intensity: integer): integer; extern;
function ClMax7219Devices: integer; extern;
function ClMax7219Brightness(device, intensity: integer): integer; extern;
function ClMax7219Sleep(device, enabled: integer): integer; extern;
function ClMax7219Clear(device: integer): integer; extern;
function ClMax7219Row(device, index, pattern: integer): integer; extern;
function ClMax7219Column(device, index, pattern: integer): integer; extern;
function ClMax7219Pixel(device, y, x, on: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
procedure ReportResult(value: integer);
begin
  ignored := ClKitPrint(value);
  ignored := ClKitPut(10)
end;
begin
  ReportResult(ClMax7219Devices);
  ReportResult(ClMax7219Row(0, 0, 1));
  ReportResult(ClMax7219Begin(9, 4));
  status := ClMax7219Begin(2, 4);
  ReportResult(status);
  if status = 0 then begin
    ReportResult(ClMax7219Devices);
    ReportResult(ClMax7219Begin(2, 16));
    ReportResult(ClMax7219Devices);
    ReportResult(ClMax7219Row(2, 0, 128));
    ReportResult(ClMax7219Column(1, 8, 2));
    ReportResult(ClMax7219Pixel(0, 7, 0, 2));
    ReportResult(ClMax7219Brightness(-1, 4));
    ReportResult(ClMax7219Sleep(0, 2));
    ReportResult(ClMax7219Clear(2));
    ReportResult(ClMax7219Row(0, 0, 128));
    ReportResult(ClMax7219Row(1, 0, 8));
    ReportResult(ClMax7219Pixel(1, 0, 1, 1));
    ReportResult(ClMax7219Pixel(1, 0, 4, 0));
    ReportResult(ClMax7219Column(1, 7, 129));
    ReportResult(ClMax7219Brightness(1, 2));
    ReportResult(ClMax7219Sleep(1, 1));
    ReportResult(ClMax7219Sleep(1, 0));
    ReportResult(ClMax7219Clear(0));
    ReportResult(ClMax7219Row(0, 7, 2));
    ReportResult(ClMax7219Devices)
  end
end.
