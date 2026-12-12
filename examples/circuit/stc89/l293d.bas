1 REM SPDX-License-Identifier: MIT
2 REM USE CRISPLIB gpio, l293d
10 motor% = FNCircuitMotorBegin(6, 4, 5)
20 IF motor% < 0 THEN END
30 IF FNCircuitDelayMs(40) <> 0 THEN GOTO 900
40 IF FNCircuitMotorForward(motor%) <> 0 THEN GOTO 900
50 IF FNCircuitDelayMs(250) <> 0 THEN GOTO 900
60 IF FNCircuitMotorCoast(motor%) <> 0 THEN GOTO 900
70 IF FNCircuitDelayMs(160) <> 0 THEN GOTO 900
80 IF FNCircuitMotorReverse(motor%) <> 0 THEN GOTO 900
90 IF FNCircuitDelayMs(260) <> 0 THEN GOTO 900
100 IF FNCircuitMotorBrake(motor%) <> 0 THEN GOTO 900
110 IF FNCircuitDelayMs(120) <> 0 THEN GOTO 900
890 idle% = FNCircuitMotorCoast(motor%)
895 IF idle% <> 0 THEN GOTO 910
896 PRINT "MOTOR OK"
897 END
900 idle% = FNCircuitMotorCoast(motor%)
910 PRINT "MOTOR ERROR"
920 END
