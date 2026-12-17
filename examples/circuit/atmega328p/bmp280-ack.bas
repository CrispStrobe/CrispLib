10 REM Read a compensated BMP280 snapshot
11 REM Temperature 2750 is 27.50 C. Pressure 9876 is 98760 Pa.
20 PIN%=19: DATA%=18: COUNT%=119: CALL clbbmp280begin(PIN%, DATA%, COUNT%, R%)
21 IF R% <> 0 THEN 920
30 PIN%=19: DATA%=18: COUNT%=119: CALL clbbmp280sample(PIN%, DATA%, COUNT%, R%)
31 IF R% <> 0 THEN 920
40 CALL clbbmp280temperaturecode(R%)
41 IF R% <> 2750 THEN 920
50 CALL clbbmp280pressure(R%)
51 IF R% <> 9876 THEN 920
60 PIN%=19: DATA%=18: COUNT%=118: CALL clbbmp280sample(PIN%, DATA%, COUNT%, R%)
61 IF R% <> -3 THEN 920
70 CALL clbbmp280temperaturecode(R%)
71 IF R% <> -1 THEN 920
80 CALL clbbmp280pressure(R%)
81 IF R% <> -1 THEN 920
800 R%=0
810 CALL clbreport(R%)
820 END
920 IF R% < 0 THEN 940
930 R%=1
940 CALL clbreport(R%)
950 END
960 DATA 0
