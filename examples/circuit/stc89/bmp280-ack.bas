10 REM Read pressure and temperature from the BMP280
11 REM Temperature 2750 is 27.50 C. Pressure 9876 is 98760 Pa.
20 SCL%=6: SDA%=7: ADDRESS%=119
22 CALL clbbmp280begin(SCL%, SDA%, ADDRESS%, R%)
24 IF R% <> 0 THEN 920
30 CALL clbbmp280sample(SCL%, SDA%, ADDRESS%, R%)
31 IF R% <> 0 THEN 920
40 CALL clbbmp280temperaturecode(R%)
41 IF R% <> 2750 THEN 920
50 CALL clbbmp280pressure(R%)
51 IF R% <> 9876 THEN 920
60 ADDRESS%=118: CALL clbbmp280sample(SCL%, SDA%, ADDRESS%, R%)
61 IF R% <> -3 THEN 920
70 CALL clbbmp280temperaturecode(R%)
71 IF R% <> -1 THEN 920
80 CALL clbbmp280pressure(R%)
81 IF R% <> -1 THEN 920
800 R%=0
810 CALL clbreport(R%)
820 END
920 R%=1
930 CALL clbreport(R%)
950 END
960 DATA 0
