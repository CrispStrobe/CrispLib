(* SPDX-License-Identifier: MIT *)
program uno_kit_nrf24_duplex_receive;
var status, ignored, index, remaining: integer;
function ClNrf24Begin(channel: integer): integer; extern;
function ClNrf24AddressWidth(width: integer): integer; extern;
function ClNrf24Radio(rate, power, crc: integer): integer; extern;
function ClNrf24AutoAck(enabled, retries, delayus: integer): integer; extern;
function ClNrf24NetworkAck(ackmask, dynmask, ackpayload, noack: integer): integer; extern;
function ClNrf24ClosePipe(pipe: integer): integer; extern;
function ClNrf24OpenPipe(pipe: integer): integer; extern;
function ClNrf24AddressByte(index, octet: integer): integer; extern;
function ClNrf24OpenTx: integer; extern;
function ClNrf24Listen(enabled: integer): integer; extern;
function ClNrf24Poll: integer; extern;
function ClNrf24Pipe: integer; extern;
function ClNrf24Byte(index: integer): integer; extern;
function ClNrf24Write(index, octet: integer): integer; extern;
function ClNrf24WriteAck(pipe, size: integer): integer; extern;
function ClNrf24Queue(size, noack: integer): integer; extern;
function ClNrf24StartTx: integer; extern;
function ClNrf24TxStatus: integer; extern;
function ClNrf24AbortTx: integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
begin
  status := ClNrf24Begin(42);
  if status = 0 then status := ClNrf24AddressWidth(4);
  if status = 0 then status := ClNrf24Radio(2000, 1, 16);
  if status = 0 then status := ClNrf24AutoAck(1, 3, 750);
  if status = 0 then status := ClNrf24NetworkAck(7, 7, 1, 1);
  if status = 0 then status := ClNrf24ClosePipe(0);
  if status = 0 then begin
    ignored := ClNrf24AddressByte(0, 19);
    status := ClNrf24OpenPipe(1)
  end;
  if status = 0 then begin
    ignored := ClNrf24AddressByte(0, 66);
    status := ClNrf24OpenPipe(2)
  end;
  if status = 0 then begin
    for index := 0 to 2 do ignored := ClNrf24Write(index, 42 + index);
    status := ClNrf24WriteAck(2, 3)
  end;
  if status = 0 then status := ClNrf24Listen(1);
  index := 0;
  while (status = 0) and (index < 3) do begin
    status := ClNrf24Poll;
    if status = 1 then begin
      ignored := ClKitPrint(ClNrf24Pipe);
      ignored := ClKitPut(32);
      ignored := ClKitPrint(ClNrf24Byte(0));
      ignored := ClKitPut(10);
      index := index + 1;
      status := 0
    end;
    ignored := ClKitWait(1)
  end;
  if status = 0 then status := ClNrf24Listen(0);
  if status = 0 then begin
    ignored := ClNrf24AddressByte(0, 80);
    status := ClNrf24OpenTx
  end;
  for index := 21 to 22 do
    if status = 0 then begin
      ignored := ClNrf24Write(0, index);
      status := ClNrf24Queue(1, 0)
    end;
  if status = 0 then begin
    ignored := ClKitWait(10);
    status := ClNrf24StartTx;
    remaining := 100;
    while (status = 0) and (remaining > 0) do begin
      ignored := ClKitWait(1);
      status := ClNrf24TxStatus;
      remaining := remaining - 1
    end
  end;
  if status = 0 then status := -3;
  ignored := ClKitPrint(status);
  ignored := ClKitPut(10);
  if status <> 1 then ignored := ClNrf24AbortTx
end.
