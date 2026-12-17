1 REM SPDX-License-Identifier: MIT
2 REM The SPI ADC returns codes 0 to 1023. A single-ended input at half the reference reads about 512.
10 REM Read the MCP3008 divider inputs
11 CALL clbrpinit(R%)
12 IF R% <> 0 THEN 920
20 A%=18: B%=19: C%=20: D%=16: CALL clbadcselect(A%, B%, C%, D%, R%)
21 IF R% <> 0 THEN 920
30 A%=0: CALL clbadcreadsingle(A%, R%)
31 IF R% <> 512 THEN 920
40 A%=3: CALL clbadcreadsingle(A%, R%)
41 IF R% <> 767 THEN 920
50 A%=0: CALL clbadcreaddifferential(A%, R%)
51 IF R% <> 512 THEN 920
60 A%=8: CALL clbadcreadsingle(A%, R%)
61 IF R% <> -1 THEN 920
800 R%=0
810 GOTO 940
920 IF R% < 0 THEN 940
930 R%=-99
940 PRINT "BUS ";R%
941 END
950 DATA 0
