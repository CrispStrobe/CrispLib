10 REM Read a compensated BMP280 snapshot
11 PIN%=5: DATA%=4: CALL clbi2cinit(PIN%, DATA%, R%)
12 IF R% <> 0 THEN 920
20 PIN%=5: DATA%=4: COUNT%=119: CALL clbbmp280begin(PIN%, DATA%, COUNT%, R%)
21 IF R% <> 0 THEN 920
30 PIN%=5: DATA%=4: COUNT%=119: CALL clbbmp280sample(PIN%, DATA%, COUNT%, R%)
31 IF R% <> 0 THEN 920
40 CALL clbbmp280temperaturecode(R%)
41 IF R% <> 2750 THEN 920
50 CALL clbbmp280pressure(R%)
51 IF R% <> 9876 THEN 920
60 PIN%=5: DATA%=4: COUNT%=118: CALL clbbmp280sample(PIN%, DATA%, COUNT%, R%)
61 IF R% <> -3 THEN 920
70 CALL clbbmp280temperaturecode(R%)
71 IF R% <> -1 THEN 920
80 CALL clbbmp280pressure(R%)
81 IF R% <> -1 THEN 920
800 PRINT "SENSOR OK"
810 END
920 PRINT "SENSOR ERROR"
921 END
