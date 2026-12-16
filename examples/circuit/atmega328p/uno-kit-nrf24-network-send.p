(* SPDX-License-Identifier: MIT *)
program uno_kit_nrf24_network_send;
var status, ignored, index: integer;
function ClNrf24Begin(channel: integer): integer; extern;
function ClNrf24AddressWidth(width: integer): integer; extern;
function ClNrf24Radio(rate, power, crc: integer): integer; extern;
function ClNrf24AutoAck(enabled, retries, delayus: integer): integer; extern;
function ClNrf24NetworkAck(ackmask, dynmask, ackpayload, noack: integer): integer; extern;
function ClNrf24AddressByte(index, octet: integer): integer; extern;
function ClNrf24OpenTx: integer; extern;
function ClNrf24Send(octet: integer): integer; extern;
function ClNrf24Poll: integer; extern;
function ClNrf24Byte(index: integer): integer; extern;
function ClNrf24Write(index, octet: integer): integer; extern;
function ClNrf24TransmitNoAck(size: integer): integer; extern;
function ClNrf24TransmitBytes(size: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClNrf24Begin(42);
  if status = 0 then status := ClNrf24AddressWidth(4);
  if status = 0 then status := ClNrf24Radio(2000, 1, 16);
  if status = 0 then status := ClNrf24AutoAck(1, 3, 750);
  if status = 0 then status := ClNrf24NetworkAck(1, 1, 1, 1);
  if status = 0 then begin
    ignored := ClNrf24AddressByte(0, 66);
    status := ClNrf24OpenTx
  end;
  if status = 0 then status := ClNrf24Send(14);
  if status = 0 then
    if ClNrf24Poll <> 1 then status := -8;
  if status = 0 then begin
    for index := 0 to 2 do begin
      if index > 0 then ignored := ClKitPut(32);
      ignored := ClKitPrint(ClNrf24Byte(index))
    end;
    ignored := ClKitPut(10);
    ignored := ClNrf24Write(0, 15);
    status := ClNrf24TransmitNoAck(1)
  end;
  if status = 0 then begin
    ignored := ClKitPrint(15);
    ignored := ClKitPut(10);
    ignored := ClNrf24AddressByte(0, 19);
    status := ClNrf24OpenTx
  end;
  if status = 0 then begin
    ignored := ClNrf24Write(0, 16);
    ignored := ClNrf24Write(1, 17);
    status := ClNrf24TransmitBytes(2)
  end;
  if status = 0 then status := 2;
  ignored := ClKitPrint(status);
  ignored := ClKitPut(10)
end.
