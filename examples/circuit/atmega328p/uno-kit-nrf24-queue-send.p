(* SPDX-License-Identifier: MIT *)
program uno_kit_nrf24_queue_send;
var status, value, attempt, polls, ignored: integer;
function ClNrf24Begin(channel: integer): integer; extern;
function ClNrf24AutoAck(enabled, retries, delayus: integer): integer; extern;
function ClNrf24Write(index, octet: integer): integer; extern;
function ClNrf24Queue(size, noack: integer): integer; extern;
function ClNrf24StartTx: integer; extern;
function ClNrf24TxStatus: integer; extern;
function ClNrf24AbortTx: integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;

begin
  status := ClNrf24Begin(76);
  if status = 0 then status := ClNrf24AutoAck(1, 5, 4000);
  for value := 14 to 16 do
    if status = 0 then begin
      status := ClNrf24Write(0, value);
      if status = 0 then status := ClNrf24Queue(1, 0)
    end;
  if status <> 0 then begin
    ignored := ClKitPrint(status);
    ignored := ClKitPut(10)
  end else begin
    ignored := ClKitPrint(ClNrf24Queue(1, 0));
    ignored := ClKitPut(10);
    status := -4;
    for attempt := 1 to 2 do
      if status = -4 then begin
        status := ClNrf24StartTx;
        polls := 100;
        while (status = 0) and (polls > 0) do begin
          ignored := ClKitWait(1);
          status := ClNrf24TxStatus;
          polls := polls - 1
        end;
        ignored := ClKitPrint(status);
        ignored := ClKitPut(10);
        if status = -4 then ignored := ClKitWait(80)
      end;
    if status <> 1 then ignored := ClNrf24AbortTx
  end
end.
