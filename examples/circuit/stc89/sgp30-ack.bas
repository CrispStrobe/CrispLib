10 REM Sgp30 snapshot
20 A%=6: B%=7: C%=88: CALL clbsgp30sample(A%, B%, C%, R%)
21 IF R% <> 0 THEN 900
30 A%=0: CALL clbsgp30hydrogenbyte(A%, R%)
31 IF R% <> 0 THEN 920
40 A%=1: CALL clbsgp30hydrogenbyte(A%, R%)
41 IF R% <> 38 THEN 920
50 A%=1: CALL clbsgp30ethanolbyte(A%, R%)
51 IF R% <> 26 THEN 920
60 A%=6: B%=7: C%=0: CALL clbsgp30sample(A%, B%, C%, R%)
61 IF R% <> -1 THEN 920
70 A%=0: CALL clbsgp30hydrogenbyte(A%, R%)
71 IF R% <> -1 THEN 920
800 R%=0
810 GOTO 940
900 GOTO 940
920 R%=-99
940 PRINT "SENSOR ";R%
941 END
950 DATA 0
