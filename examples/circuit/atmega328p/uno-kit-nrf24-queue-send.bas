REM SPDX-License-Identifier: MIT
state% = FNCircuitNrf24Begin(76)
IF state% = 0 THEN state% = FNCircuitNrf24AutoAck(1, 5, 4000)
FOR octet% = 14 TO 16
  IF state% = 0 THEN state% = FNCircuitNrf24Write(0, octet%)
  IF state% = 0 THEN state% = FNCircuitNrf24Queue(1, 0)
NEXT
IF state% <> 0 THEN PRINT state% : END
PRINT FNCircuitNrf24Queue(1, 0)
state% = -4
FOR attempt% = 1 TO 2
  IF state% = -4 THEN
    state% = FNCircuitNrf24StartTx
    polls% = 100
    WHILE state% = 0 AND polls% > 0
      ignored% = FNCircuitKitWait(1)
      state% = FNCircuitNrf24TxStatus
      polls% = polls% - 1
    ENDWHILE
    PRINT state%
    IF state% = -4 THEN ignored% = FNCircuitKitWait(80)
  ENDIF
NEXT
IF state% <> 1 THEN ignored% = FNCircuitNrf24AbortTx
