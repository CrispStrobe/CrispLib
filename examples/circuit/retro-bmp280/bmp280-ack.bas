10 REM Read a compensated BMP280 snapshot
11 REM Temperature 2750 is 27.50 C. Pressure 9876 is 98760 Pa.
20 SCL%=14: SDA%=15: ADDR%=119: CALL clbbmp280begin(SCL%, SDA%, ADDR%, R%)
21 IF R% <> 0 THEN 920
30 SCL%=14: SDA%=15: ADDR%=119: CALL clbbmp280sample(SCL%, SDA%, ADDR%, R%)
31 IF R% <> 0 THEN 920
40 CALL clbbmp280temperaturecode(R%)
41 IF R% <> 2750 THEN 920
50 CALL clbbmp280pressure(R%)
51 IF R% <> 9876 THEN 920
60 SCL%=14: SDA%=15: ADDR%=118: CALL clbbmp280sample(SCL%, SDA%, ADDR%, R%)
61 IF R% <> -3 THEN 920
70 CALL clbbmp280temperaturecode(R%)
71 IF R% <> -1 THEN 920
80 CALL clbbmp280pressure(R%)
81 IF R% <> -1 THEN 920
800 PRINT "SENSOR OK"
810 END
920 PRINT "SENSOR ERROR"
930 END
950 DATA 0
