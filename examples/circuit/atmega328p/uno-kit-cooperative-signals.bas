10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitBuzzerBegin(6, 1) <> 0 OR FNCircuitRelayBegin(8, 0) <> 0 THEN GOTO 900
30 ignored% = FNCircuitKitWait(5)
40 IF FNCircuitBuzzerStart(40) <> 0 OR FNCircuitRelayPulseStart(70) <> 0 THEN GOTO 900
50 active% = FNCircuitSignalsPoll
60 IF active% = 3 THEN ignored% = FNCircuitKitWait(1): GOTO 50
70 IF active% <> 2 THEN GOTO 900
80 IF FNCircuitBuzzerBegin(5, 1) <> 0 OR FNCircuitBuzzerToneStart(500, 80) <> 0 THEN GOTO 900
90 REM Each poll also leaves time to service another input or peripheral.
100 active% = FNCircuitSignalsPoll
110 IF active% = 3 THEN GOTO 100
120 IF active% <> 1 OR FNCircuitRelayPulseStart(200) <> 0 THEN GOTO 900
130 REM Deliberately miss several tone edges before polling and cancelling.
140 ignored% = FNCircuitKitWait(7)
150 IF FNCircuitSignalsPoll <> 3 THEN GOTO 900
160 IF FNCircuitRelayCancel <> 0 OR FNCircuitBuzzerSilence <> 0 OR FNCircuitSignalsPoll <> 0 THEN GOTO 900
170 REM The blocking relay call continues to service the scheduled buzzer.
180 IF FNCircuitBuzzerBegin(6, 1) <> 0 OR FNCircuitBuzzerStart(10) <> 0 OR FNCircuitRelayPulse(25) <> 0 THEN GOTO 900
190 IF FNCircuitSignalsPoll <> 0 THEN GOTO 900
200 PRINT "Cooperative signals ready": END
900 ignored% = FNCircuitBuzzerSilence
910 ignored% = FNCircuitRelayCancel
920 PRINT "Cooperative signals failed"
