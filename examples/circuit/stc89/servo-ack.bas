10 REM Move a servo to each endpoint
20 PIN%=0: DATA%=1: COUNT%=12: CALL clbservopulse(PIN%, DATA%, COUNT%, R%)
21 IF R% <> 0 THEN 920
30 PIN%=0: DATA%=2: COUNT%=12: CALL clbservopulse(PIN%, DATA%, COUNT%, R%)
31 IF R% <> 0 THEN 920
40 PIN%=0: DATA%=0: COUNT%=12: CALL clbservopulse(PIN%, DATA%, COUNT%, R%)
41 IF R% <> -1 THEN 920
50 PIN%=0: DATA%=2: COUNT%=0: CALL clbservopulse(PIN%, DATA%, COUNT%, R%)
51 IF R% <> -1 THEN 920
800 PRINT "SERVO OK"
810 END
920 PRINT "SERVO ERROR"
950 END
960 DATA 0
