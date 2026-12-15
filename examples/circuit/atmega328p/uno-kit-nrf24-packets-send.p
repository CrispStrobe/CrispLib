(* SPDX-License-Identifier: MIT *)
program uno_kit_nrf24_packets_send;
var status, ignored, size, index: integer;
function ClNrf24Begin(channel: integer): integer; extern;
function ClNrf24AutoAck(enabled, retries, delayus: integer): integer; extern;
function ClNrf24Dynamic(enabled: integer): integer; extern;
function ClNrf24Write(index, octet: integer): integer; extern;
function ClNrf24TransmitBytes(size: integer): integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;

begin
  status := ClNrf24Begin(76);
  if status = 0 then status := ClNrf24AutoAck(1, 5, 4000);
  if status = 0 then status := ClNrf24Dynamic(1);
  if status <> 0 then begin
    ignored := ClKitPrint(status);
    ignored := ClKitPut(10)
  end else begin
    size := 1;
    repeat
      if size = 1 then ignored := ClNrf24Write(0, 14)
      else for index := 0 to 31 do ignored := ClNrf24Write(index, 71 + index);
      status := ClNrf24TransmitBytes(size);
      if status = 0 then begin
        ignored := ClKitPrint(size);
        size := 33 - size
      end else ignored := ClKitPrint(status);
      ignored := ClKitPut(10);
      ignored := ClKitWait(100)
    until false
  end
end.
