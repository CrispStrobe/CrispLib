10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitAnalogBegin <> 0 THEN END
30 IF FNCircuitAnalogSwitchBegin(2, 1) <> 0 THEN END
40 x% = FNCircuitAnalogRead(0)
50 y% = FNCircuitAnalogRead(1)
60 t% = FNCircuitAnalogRead(2)
70 IF x% < 0 OR y% < 0 OR t% < 0 THEN PRINT "ADC error": END
80 PRINT x%; " "; y%; " "; t%
90 xAxis% = FNCircuitAnalogAxis(x%, 0, 512, 1023, 20)
100 yAxis% = FNCircuitAnalogAxis(y%, 0, 512, 1023, 20)
110 temperature% = FNCircuitAnalogTemperature(t%, 1)
120 PRINT xAxis%; " "; yAxis%; " "; temperature%; " "; FNCircuitAnalogSwitchLevel
130 ignored% = FNCircuitKitWait(250)
140 GOTO 40
