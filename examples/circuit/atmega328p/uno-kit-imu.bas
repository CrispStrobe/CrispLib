10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitQmi8658cBegin(0) <> 0 THEN PRINT "QMI8658C missing": END
30 status% = FNCircuitQmi8658cSample
40 IF status% < 0 THEN PRINT "I2C read error": END
50 IF status% = 0 THEN GOTO 80
60 PRINT "accel X raw low/high: "; FNCircuitQmi8658cByte(0, 0); " / "; FNCircuitQmi8658cByte(0, 1)
80 ignored% = FNCircuitKitWait(50)
90 GOTO 30
