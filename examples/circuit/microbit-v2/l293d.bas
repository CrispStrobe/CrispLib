1 REM SPDX-License-Identifier: MIT
2 REM USE CRISPLIB gpio, l293d
10 motor% = FNCircuitMotorBegin(8, 12, 16)
20 IF motor% < 0 THEN END
30 IF FNCircuitDelayMs(30) <> 0 THEN GOTO 900
40 IF FNCircuitMotorForward(motor%) <> 0 THEN GOTO 900
50 IF FNCircuitDelayMs(120) <> 0 THEN GOTO 900
60 IF FNCircuitMotorCoast(motor%) <> 0 THEN GOTO 900
70 IF FNCircuitDelayMs(50) <> 0 THEN GOTO 900
80 IF FNCircuitMotorReverse(motor%) <> 0 THEN GOTO 900
90 IF FNCircuitDelayMs(130) <> 0 THEN GOTO 900
100 IF FNCircuitMotorBrake(motor%) <> 0 THEN GOTO 900
110 IF FNCircuitDelayMs(70) <> 0 THEN GOTO 900
900 idle% = FNCircuitMotorCoast(motor%)
910 END
