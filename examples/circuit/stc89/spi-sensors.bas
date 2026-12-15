10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitMatrixSelect(2, 3, 5) <> 0 THEN 900
30 IF FNCircuitMatrixBegin(7) <> 0 THEN 900
40 IF FNCircuitMatrixRow(0, 129) <> 0 THEN 900
50 IF FNCircuitMatrixRow(7, 129) <> 0 THEN 900
60 IF FNCircuitAdcSelect(2, 3, 0, 4) <> 0 THEN 900
70 IF FNCircuitAdcReadSingle(0) <> 512 THEN 900
80 IF FNCircuitLightBegin(6, 7, 92) <> 0 THEN 900
90 IF FNCircuitLightSample(6, 7, 92) <> 0 THEN 900
100 IF FNCircuitLightHighByte <> 156 THEN 900
110 IF FNCircuitAngleRaw(6, 7) <> 3072 THEN 900
120 IF FNCircuitOledPageBegin(6, 7, 60) <> 0 THEN 900
130 IF FNCircuitOledPageWrite(6, 7, 60, 7, 127, 165) <> 0 THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
