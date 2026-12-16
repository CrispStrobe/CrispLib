REM SPDX-License-Identifier: MIT
state% = FNCircuitNrf24Begin(42)
IF state% = 0 THEN state% = FNCircuitNrf24AddressWidth(4)
IF state% = 0 THEN state% = FNCircuitNrf24Radio(2000, 1, 16)
IF state% = 0 THEN state% = FNCircuitNrf24ClosePipe(0)
IF state% = 0 THEN state% = FNCircuitNrf24AddressByte(0, 19)
IF state% = 0 THEN state% = FNCircuitNrf24OpenPipe(1)
IF state% = 0 THEN state% = FNCircuitNrf24AddressByte(0, 66)
IF state% = 0 THEN state% = FNCircuitNrf24OpenPipe(2)
REM Enable automatic acknowledgement and dynamic lengths on pipes 1 and 2.
IF state% = 0 THEN state% = FNCircuitNrf24NetworkAck(6, 6, 1, 1)
IF state% = 0 THEN state% = FNCircuitNrf24Write(0, 42)
IF state% = 0 THEN state% = FNCircuitNrf24Write(1, 43)
IF state% = 0 THEN state% = FNCircuitNrf24Write(2, 44)
IF state% = 0 THEN state% = FNCircuitNrf24WriteAck(2, 3)
IF state% = 0 THEN state% = FNCircuitNrf24Listen(1)
IF state% < 0 THEN PRINT state% : END
REPEAT
  state% = FNCircuitNrf24Poll
  IF state% = 1 THEN
    pipe% = FNCircuitNrf24Pipe
    first% = FNCircuitNrf24Byte(0)
    IF FNCircuitNrf24Length = 1 THEN
      PRINT pipe%; " "; first%
    ELSE
      PRINT pipe%; " "; first%; " "; FNCircuitNrf24Byte(1)
    ENDIF
  ELSE
    IF state% < 0 THEN PRINT state%
  ENDIF
  ignored% = FNCircuitKitWait(2)
UNTIL FALSE
