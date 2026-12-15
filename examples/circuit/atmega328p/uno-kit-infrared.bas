10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitIrNecBegin(11) <> 0 THEN PRINT "IR setup failed": END
30 status% = FNCircuitIrNecPoll
40 IF status% <= 0 THEN GOTO 30
50 PRINT FNCircuitIrNecAddressByte(0); "/"; FNCircuitIrNecAddressByte(1); " "; FNCircuitIrNecCommand; " "; status%
60 GOTO 30
