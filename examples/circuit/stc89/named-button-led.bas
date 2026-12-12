10 REM SPDX-License-Identifier: MIT
20 REM USE CRISPLIB gpio
30 state% = 0
40 IF FNCircuitGpioInputPullup(0) <> 0 THEN END
50 IF FNCircuitGpioOutput(7) <> 0 THEN END
60 IF FNCircuitGpioWrite(7, 1) <> 0 THEN END
70 IF FNCircuitDelayMs(1) <> 0 THEN GOTO 900
80 level% = FNCircuitGpioRead(0)
90 IF level% < 0 THEN GOTO 900
100 state% = FNCircuitButtonDebounce(state%, 1 - level%, 5)
110 IF state% < 0 THEN GOTO 900
120 IF FNCircuitGpioWrite(7, 1 - state% MOD 2) <> 0 THEN GOTO 900
130 GOTO 70
900 idle% = FNCircuitGpioWrite(7, 1)
910 PRINT "GPIO ERROR"
920 END
