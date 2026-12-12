10 REM SPDX-License-Identifier: MIT
20 REM USE CRISPLIB gpio
30 state% = 0
40 IF FNCircuitGpioInputPullup(0) <> 0 THEN END
50 IF FNCircuitGpioOutput(16) <> 0 THEN END
60 level% = FNCircuitGpioRead(0)
70 IF level% < 0 THEN GOTO 900
80 state% = FNCircuitButtonDebounce(state%, 1 - level%, 5)
90 IF state% < 0 THEN GOTO 900
100 IF FNCircuitGpioWrite(16, state% MOD 2) <> 0 THEN GOTO 900
110 IF FNCircuitDelayMs(5) <> 0 THEN GOTO 900
120 GOTO 60
900 idle% = FNCircuitGpioWrite(16, 0)
910 END
