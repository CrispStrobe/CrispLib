1 REM SPDX-License-Identifier: MIT
10 REM Read back February 29 on the fixed DS3231 bus. SCL is PA0 and SDA is PA1.
20 scl%=0:sda%=1
30 IF FNCircuitRtcSetDateTime(2023,2,29,23,58,59) <> -1 THEN GOTO 900
40 IF FNCircuitRtcSetDateTime(2024,2,29,23,58,59) <> 0 THEN GOTO 900
50 IF FNCircuitRtcReadClock(scl%,sda%) <> 0 THEN GOTO 900
60 IF FNCircuitRtcYear <> 24 OR FNCircuitRtcMonth <> 2 OR FNCircuitRtcDay <> 29 THEN GOTO 900
70 IF FNCircuitRtcHour <> 23 OR FNCircuitRtcMinute <> 58 OR FNCircuitRtcSecond <> 59 THEN GOTO 900
75 IF FNCircuitRtcWeekday <> 5 THEN GOTO 900
80 PRINT "CALENDAR OK"
90 END
900 PRINT "CALENDAR FAILED"
910 END
