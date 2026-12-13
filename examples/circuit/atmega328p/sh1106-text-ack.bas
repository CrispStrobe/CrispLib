10 REM Draw buffered text, then send all eight pages.
20 BUS%=2450: ADDRESS%=60: DARK%=0: LIGHT%=1: OFFSET%=2
30 CALL clbsh1106begin(BUS%,ADDRESS%,OFFSET%,R%)
40 IF R% <> 0 THEN 900
50 CALL clboledfill(DARK%,R%)
60 IF R% <> 0 THEN 900
100 X%=0: Y%=5: CALL clboledcapture(X%,Y%,LIGHT%,R%)
110 IF R% <> 0 THEN 900
120 PRINT "SH1106"
130 CALL clboledrestore(R%)
140 IF R% <> 0 THEN 900
200 X%=20: Y%=23: CALL clboledcapture(X%,Y%,LIGHT%,R%)
210 IF R% <> 0 THEN 900
220 PRINT "OLED-READY"
230 CALL clboledrestore(R%)
240 IF R% <> 0 THEN 900
300 X%=126: Y%=61: CALL clboledcapture(X%,Y%,LIGHT%,R%)
310 IF R% <> 0 THEN 900
320 PRINT "X"
330 CALL clboledrestore(R%)
340 IF R% <> 0 THEN 900
400 CALL clboledshow(R%)
410 IF R% <> 0 THEN 900
500 CALL clbreport(R%)
510 END
900 R%=1
910 CALL clbreport(R%)
920 END
