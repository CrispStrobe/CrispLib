(* SPDX-License-Identifier: MIT *)
program uno_kit_nrf24_receive;
var status, ignored: integer;
function ClNrf24Begin(channel: integer): integer; extern;
function ClNrf24AutoAck(enabled, retries, delayus: integer): integer; extern;
function ClNrf24Listen(enabled: integer): integer; extern;
function ClNrf24Poll: integer; extern;
function ClNrf24Byte(index: integer): integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClNrf24Begin(76);
  if status = 0 then status := ClNrf24AutoAck(1, 5, 4000);
  if status = 0 then status := ClNrf24Listen(1);
  if status = 0 then
    repeat
      status := ClNrf24Poll;
      if status = 1 then begin
        ignored := ClKitPrint(ClNrf24Byte(0));
        ignored := ClKitPut(10)
      end else if status < 0 then begin
        ignored := ClKitPrint(status);
        ignored := ClKitPut(10)
      end;
      ignored := ClKitWait(10)
    until false
  else begin
    ignored := ClKitPrint(status);
    ignored := ClKitPut(10)
  end
end.
