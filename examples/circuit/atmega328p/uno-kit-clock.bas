10 REM SPDX-License-Identifier: MIT
20 REM Set once when commissioning: status% = FNCircuitDs1307Set(2026, 12, 15, 12, 0, 0)
30 IF FNCircuitDs1307Running <> 1 THEN PRINT "Check DS1307 or set its time": END
40 IF FNCircuitDs1307Read <> 0 THEN PRINT "Invalid DS1307 time or bus error": END
50 PRINT FNCircuitDs1307Field(2); ":"; FNCircuitDs1307Field(1); ":"; FNCircuitDs1307Field(0)
60 ignored% = FNCircuitKitWait(1000)
70 GOTO 40
