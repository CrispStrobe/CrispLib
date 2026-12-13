10 REM 4x4 matrix keypad
20 A%=16: B%=12: CALL clbkeypad4scan(A%, B%, R%)
21 IF R% <> 10 THEN 900
30 A%=16: B%=16: CALL clbkeypad4scan(A%, B%, R%)
31 IF R% <> -1 THEN 900
40 A%=100: CALL clbdelayms(A%, R%)
41 IF R% <> 0 THEN 900
700 A%=16: B%=12: CALL clbkeypad4scan(A%, B%, R%)
710 IF R% = 0 THEN 820
720 IF R% <> 10 THEN 900
800 PRINT "BUS OK"
810 END
820 PRINT "LIVE OK"
830 GOTO 800
900 PRINT "BUS ERROR"
910 END
950 DATA 0
