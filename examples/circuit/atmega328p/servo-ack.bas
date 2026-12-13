10 REM Move a servo to each endpoint
20 PIN%=9: DATA%=1: COUNT%=12: CALL clbservopulse(PIN%, DATA%, COUNT%, R%)
21 IF R% <> 0 THEN 920
30 PIN%=9: DATA%=2: COUNT%=12: CALL clbservopulse(PIN%, DATA%, COUNT%, R%)
31 IF R% <> 0 THEN 920
40 PIN%=9: DATA%=0: COUNT%=12: CALL clbservopulse(PIN%, DATA%, COUNT%, R%)
41 IF R% <> -1 THEN 920
50 PIN%=9: DATA%=2: COUNT%=0: CALL clbservopulse(PIN%, DATA%, COUNT%, R%)
51 IF R% <> -1 THEN 920
800 R%=0
810 CALL clbreport(R%)
820 END
920 IF R% < 0 THEN 940
930 R%=1
940 CALL clbreport(R%)
950 END
960 DATA 0
