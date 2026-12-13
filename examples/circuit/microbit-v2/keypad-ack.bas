10 REM micro:bit V2 rows P0/P1/P2/P8, columns P12/P13/P14/P16
20 R0%=0:R1%=1:R2%=2:R3%=8:C0%=12:C1%=13:C2%=14:C3%=16
21 CALL clbkeypad4scancolumns(C0%,C1%,C2%,C3%,K%)
22 IF K%<>-1 THEN 900
23 CALL clbkeypad4setrows(R0%,R1%,R2%,R3%,K%)
24 IF K%<>0 THEN 900
25 CALL clbkeypad4setrows(R0%,R1%,R2%,R2%,K%)
26 IF K%<>-1 THEN 900
30 CALL clbkeypad4scancolumns(C0%,C1%,C2%,C3%,K%)
40 IF K%=-2 THEN 210
50 IF K%<>10 THEN 900
60 CALL clbkeypad4scancolumns(C0%,C1%,C2%,R3%,K%)
70 IF K%<>-1 THEN 900
80 MISSING%=7
90 CALL clbkeypad4scancolumns(C0%,C1%,C2%,MISSING%,K%)
100 IF K%<>-1 THEN 900
110 MS%=100:CALL clbdelayms(MS%,S%)
120 IF S%<>0 THEN 900
130 CALL clbkeypad4scancolumns(C0%,C1%,C2%,C3%,K%)
140 IF K%=0 THEN 230
150 IF K%<>10 THEN 900
160 S%=4:GOTO 920
210 S%=2:GOTO 920
230 S%=3:GOTO 920
900 S%=1
920 CALL clbkeyreport(S%)
930 END
