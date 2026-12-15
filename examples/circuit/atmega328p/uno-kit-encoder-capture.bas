10 REM SPDX-License-Identifier: MIT
20 REM Encoder A/CLK D10, B/DT D11, switch D12, shared ground.
30 IF FNCircuitEncoderBegin(4) <> 0 OR FNCircuitEncoderCapture(1) <> 0 THEN PRINT "Encoder capture unavailable": END
40 PRINT "Turn the encoder and press its switch"
50 previous% = FNCircuitEncoderButton
60 REM A slow main loop still gets all the detents captured by PCINT0.
70 ignored% = FNCircuitKitWait(10)
80 movement% = FNCircuitEncoderPoll
90 IF movement% <> 0 THEN PRINT "ENC "; FNCircuitEncoderPosition
100 button% = FNCircuitEncoderButton
110 IF button% <> previous% THEN PRINT "SW "; button%: previous% = button%
120 GOTO 70
