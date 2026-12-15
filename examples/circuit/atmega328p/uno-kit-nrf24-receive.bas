REM SPDX-License-Identifier: MIT
REM Match the sender's channel, fixed length and five address octets.
state% = FNCircuitNrf24Begin(76)
IF state% = 0 THEN state% = FNCircuitNrf24AutoAck(1, 5, 4000)
IF state% = 0 THEN state% = FNCircuitNrf24Listen(1)
IF state% < 0 THEN PRINT "Radio setup failed "; state% : END
REPEAT
  state% = FNCircuitNrf24Poll
  IF state% = 1 THEN
    PRINT "Received "; FNCircuitNrf24Byte(0)
  ELSE
    IF state% < 0 THEN PRINT "Radio status "; state%
  ENDIF
  ignored% = FNCircuitKitWait(10)
UNTIL FALSE
