(* SPDX-License-Identifier: MIT *)
program uno_kit_nrf24_send;
var status, ignored: integer;
function ClNrf24Begin(channel: integer): integer; extern;
function ClNrf24AutoAck(enabled, retries, delayus: integer): integer; extern;
function ClNrf24Send(octet: integer): integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClNrf24Begin(76);
  if status = 0 then status := ClNrf24AutoAck(1, 5, 4000);
  if status = 0 then
    repeat
      status := ClNrf24Send(14);
      if status = 0 then
        ignored := ClKitPrint(14)
      else
        ignored := ClKitPrint(status);
      ignored := ClKitPut(10);
      ignored := ClKitWait(100)
    until false
  else begin
    ignored := ClKitPrint(status);
    ignored := ClKitPut(10)
  end
end.
