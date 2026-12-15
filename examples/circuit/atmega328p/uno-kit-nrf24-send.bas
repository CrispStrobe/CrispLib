REM SPDX-License-Identifier: MIT
REM Connect the nRF24L01+ to 3.3 V, GND and Uno D9 through D13.
REM Match channel 76 and the default address on the receiving Uno.
state% = FNCircuitNrf24Begin(76)
IF state% = 0 THEN state% = FNCircuitNrf24AutoAck(1, 5, 4000)
IF state% < 0 THEN PRINT "Radio setup failed "; state% : END
REPEAT
  state% = FNCircuitNrf24Send(14)
  IF state% = 0 THEN
    PRINT "Sent "; 14
  ELSE
    PRINT "Radio status "; state%
  ENDIF
  ignored% = FNCircuitKitWait(100)
UNTIL FALSE
