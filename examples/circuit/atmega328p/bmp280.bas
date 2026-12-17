10 REM Read a compensated BMP280 snapshot
11 REM Temperature 2750 is 27.50 C. Pressure 9876 is 98760 Pa.
20 result% = FNCircuitBmp280Begin(19, 18, 119)
21 IF result% <> 0 THEN GOTO 920
30 result% = FNCircuitBmp280Sample(19, 18, 119)
31 IF result% <> 0 THEN GOTO 920
40 result% = FNCircuitBmp280TemperatureCode()
41 IF result% <> 2750 THEN GOTO 920
50 result% = FNCircuitBmp280Pressure()
51 IF result% <> 9876 THEN GOTO 920
60 result% = FNCircuitBmp280Sample(19, 18, 118)
61 IF result% <> -3 THEN GOTO 920
70 result% = FNCircuitBmp280TemperatureCode()
71 IF result% <> -1 THEN GOTO 920
80 result% = FNCircuitBmp280Pressure()
81 IF result% <> -1 THEN GOTO 920
800 PRINT "SENSOR OK"
810 END
920 PRINT "SENSOR ERROR"
921 END
