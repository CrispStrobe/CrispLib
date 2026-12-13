10 REM Write four rows through the LCD console.
20 SCL%=19: SDA%=18: ADDRESS%=39: BACKLIGHT%=1
30 CALL clblcd20begin(SCL%,SDA%,ADDRESS%,BACKLIGHT%,R%)
40 IF R% <> 0 THEN 900
50 CALL clblcd20clear(R%)
60 IF R% <> 0 THEN 900
100 X%=0: Y%=0: CALL clblcd20cursor(X%,Y%,R%)
110 IF R% <> 0 THEN 900
120 CALL clblcdcapture(R%)
130 IF R% <> 0 THEN 900
140 PRINT "CRISPLIB"
150 CALL clblcdrestore(R%)
160 IF R% <> 0 THEN 900
200 X%=2: Y%=1: CALL clblcd20cursor(X%,Y%,R%)
210 IF R% <> 0 THEN 900
220 CALL clblcdcapture(R%)
230 IF R% <> 0 THEN 900
240 PRINT "READY"
250 CALL clblcdrestore(R%)
260 IF R% <> 0 THEN 900
300 X%=0: Y%=2: CALL clblcd20cursor(X%,Y%,R%)
310 IF R% <> 0 THEN 900
320 CALL clblcdcapture(R%)
330 IF R% <> 0 THEN 900
340 PRINT "ROW-THREE"
350 CALL clblcdrestore(R%)
360 IF R% <> 0 THEN 900
400 X%=15: Y%=3: CALL clblcd20cursor(X%,Y%,R%)
410 IF R% <> 0 THEN 900
420 CALL clblcdcapture(R%)
430 IF R% <> 0 THEN 900
440 PRINT "EDGE!"
450 CALL clblcdrestore(R%)
460 IF R% <> 0 THEN 900
500 CALL clbreport(R%)
510 END
900 R%=1
910 CALL clbreport(R%)
920 END
