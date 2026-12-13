10 REM TMP36 voltage through MCP3008
20 A%=2: B%=3: C%=6: D%=4: CALL clbadcselect(A%, B%, C%, D%, R%)
21 IF R% <> 0 THEN 900
30 A%=0: B%=5000: CALL clbtmp36millivolts(A%, B%, R%)
31 IF R% <> 747 THEN 900
40 A%=100: CALL clbdelayms(A%, R%)
41 IF R% <> 0 THEN 900
700 A%=0: B%=5000: CALL clbtmp36millivolts(A%, B%, R%)
710 IF R% = 400 THEN 820
720 IF R% <> 747 THEN 900
800 PRINT "BUS OK"
810 END
820 PRINT "LIVE OK"
830 GOTO 800
900 PRINT "BUS ERROR"
910 END
950 DATA 0
