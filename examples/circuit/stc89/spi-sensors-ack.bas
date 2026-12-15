10 REM SPDX-License-Identifier: MIT
20 A0%=2: A1%=3: A2%=5: CALL clbmatrixselect(A0%,A1%,A2%,R%)
21 IF R% <> 0 THEN 900
30 A0%=7: CALL clbmatrixbegin(A0%,R%)
31 IF R% <> 0 THEN 900
40 A0%=0: A1%=129: CALL clbmatrixrow(A0%,A1%,R%)
41 IF R% <> 0 THEN 900
50 A0%=7: A1%=129: CALL clbmatrixrow(A0%,A1%,R%)
51 IF R% <> 0 THEN 900
60 A0%=2: A1%=3: A2%=0: A3%=4: CALL clbadcselect(A0%,A1%,A2%,A3%,R%)
61 IF R% <> 0 THEN 900
70 A0%=0: CALL clbadcreadsingle(A0%,R%)
71 IF R% <> 512 THEN 900
80 A0%=6: A1%=7: A2%=92: CALL clblightbegin(A0%,A1%,A2%,R%)
81 IF R% <> 0 THEN 900
90 A0%=6: A1%=7: A2%=92: CALL clblightsample(A0%,A1%,A2%,R%)
91 IF R% <> 0 THEN 900
100 CALL clblighthighbyte(R%)
101 IF R% <> 156 THEN 900
110 A0%=6: A1%=7: CALL clbangleraw(A0%,A1%,R%)
111 IF R% <> 3072 THEN 900
120 A0%=6: A1%=7: A2%=60: CALL clboledpagebegin(A0%,A1%,A2%,R%)
121 IF R% <> 0 THEN 900
130 A0%=6: A1%=7: A2%=60: A3%=7: A4%=127: A5%=165: CALL clboledpagewrite(A0%,A1%,A2%,A3%,A4%,A5%,R%)
131 IF R% <> 0 THEN 900
800 R%=0: GOTO 920
900 R%=1
920 CALL clbreport(R%)
930 END
