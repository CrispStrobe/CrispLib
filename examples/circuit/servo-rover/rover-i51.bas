1 REM SPDX-License-Identifier: MIT
5 REM ACK BASIC on STC89 or STC12. Link with rover-ack.c.
6 REM Keep the calls inline so the GOSUB return table stays out of these small RAM images.
10 LN%=1500:RN%=1500:CALL rbinit(S%)
20 F%=25:CALL rbmove(LN%,RN%,F%,S%)
30 FOR I%=1 TO 4
35 IF S%<>0 THEN 90
40 A%=LN%+200:B%=RN%-200:F%=50:CALL rbmove(A%,B%,F%,S%)
45 IF S%<>0 THEN 90
50 F%=10:CALL rbmove(LN%,RN%,F%,S%)
55 IF S%<>0 THEN 90
60 A%=LN%+150:B%=RN%+150:F%=25:CALL rbmove(A%,B%,F%,S%)
65 IF S%<>0 THEN 90
70 F%=10:CALL rbmove(LN%,RN%,F%,S%)
80 NEXT I%
90 CALL rbhold(LN%,RN%)
100 END
