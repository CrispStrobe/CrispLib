REM SPDX-License-Identifier: MIT
REM Use the same channel, address, ACK and dynamic mode on both radios.
state% = FNCircuitNrf24Begin(76)
IF state% = 0 THEN state% = FNCircuitNrf24AutoAck(1, 5, 4000)
IF state% = 0 THEN state% = FNCircuitNrf24Dynamic(1)
IF state% = 0 THEN state% = FNCircuitNrf24Listen(1)
IF state% < 0 THEN PRINT state% : END
REPEAT
  state% = FNCircuitNrf24Poll
  IF state% = 1 THEN
    size% = FNCircuitNrf24Length
    PRINT size%; " "; FNCircuitNrf24Byte(0); " "; FNCircuitNrf24Byte(size% - 1)
  ELSE
    IF state% < 0 THEN PRINT state%
  ENDIF
  ignored% = FNCircuitKitWait(10)
UNTIL FALSE
