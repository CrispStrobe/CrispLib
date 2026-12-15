REM SPDX-License-Identifier: MIT
REM Connect the IR LED circuit to D3 on a 16 MHz Uno or classic Nano.
status% = FNCircuitIrNecSend(0, 0, 69, 0)
IF status% = 0 THEN
  ignored% = FNCircuitKitWait(43)
  status% = FNCircuitIrNecSendRepeat
ENDIF
IF status% = 0 THEN
  ignored% = FNCircuitKitWait(100)
  status% = FNCircuitIrNecSend(52, 18, 165, 1)
ENDIF
PRINT status%
END
