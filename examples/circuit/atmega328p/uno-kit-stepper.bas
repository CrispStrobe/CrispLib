10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitStepperBegin(250) <> 0 THEN END
30 IF FNCircuitStepperMoveTo(8) <> 0 THEN END
40 IF FNCircuitStepperMoving = 0 THEN GOTO 70
50 status% = FNCircuitStepperRun
60 GOTO 40
70 status% = FNCircuitKitWait(4)
75 IF FNCircuitStepperMoveTo(0) <> 0 THEN END
80 IF FNCircuitStepperMoving = 0 THEN GOTO 110
90 status% = FNCircuitStepperRun
100 GOTO 80
110 status% = FNCircuitKitWait(4)
120 status% = FNCircuitStepperRelease
130 END
