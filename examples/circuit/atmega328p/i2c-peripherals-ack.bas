10 REM SPDX-License-Identifier: MIT
11 REM The AVR console can capture PRINT on the LCD.
20 SCL%=19: SDA%=18: ADDRESS%=32: BYTE%=251
30 CALL clbpcf8574write(SCL%,SDA%,ADDRESS%,BYTE%,R%)
40 IF R% <> -2 THEN 80
50 MS%=5: CALL clbdelayms(MS%,R%)
55 IF R% <> 0 THEN 910
60 CALL clbpcf8574write(SCL%,SDA%,ADDRESS%,BYTE%,R%)
70 IF R% = -2 THEN 900
80 IF R% <> 0 THEN 910
100 A%=32: CALL clbpcf8574read(SCL%,SDA%,A%,R%)
101 IF R% <> 251 THEN 910
110 A%=33: CALL clbpcf8574read(SCL%,SDA%,A%,R%)
111 IF R% <> -3 THEN 910
120 A%=39: B%=1: CALL clblcd16begin(SCL%,SDA%,A%,B%,R%)
121 IF R% <> 0 THEN 910
130 CALL clblcd16clear(R%)
131 IF R% <> 0 THEN 910
140 A%=0: B%=0: CALL clblcd16cursor(A%,B%,R%)
141 IF R% <> 0 THEN 910
150 CALL clblcdcapture(R%)
151 IF R% <> 0 THEN 910
160 PRINT "CRISP"
170 CALL clblcdrestore(R%)
171 IF R% <> 0 THEN 910
180 A%=2: B%=1: CALL clblcd16cursor(A%,B%,R%)
181 IF R% <> 0 THEN 910
190 CALL clblcdcapture(R%)
191 IF R% <> 0 THEN 910
200 PRINT "OK"
210 CALL clblcdrestore(R%)
211 IF R% <> 0 THEN 910
220 A%=12: CALL clbrtcsetsecond(SCL%,SDA%,A%,R%)
221 IF R% <> 0 THEN 910
230 CALL clbrtcreadclock(SCL%,SDA%,R%)
231 IF R% <> 0 THEN 910
240 CALL clbrtcsecond(R%)
241 IF R% <> 12 THEN 910
250 CALL clbrtctemperaturecode(SCL%,SDA%,R%)
251 IF R% <> 471 THEN 910
260 A%=97: B%=3072: CALL clbdacwrite(SCL%,SDA%,A%,B%,R%)
261 IF R% <> 0 THEN 910
270 A%=97: CALL clbdacread(SCL%,SDA%,A%,R%)
271 IF R% <> 3072 THEN 910
280 A%=80: B%=255: C%=195: CALL clbeepromwritebyte(SCL%,SDA%,A%,B%,C%,R%)
281 IF R% <> 0 THEN 910
290 A%=80: B%=255: CALL clbeepromreadbyte(SCL%,SDA%,A%,B%,R%)
291 IF R% <> 195 THEN 910
300 A%=81: B%=255: C%=166: CALL clbeepromwritebyte(SCL%,SDA%,A%,B%,C%,R%)
301 IF R% <> 0 THEN 910
310 A%=81: B%=255: CALL clbeepromreadbyte(SCL%,SDA%,A%,B%,R%)
311 IF R% <> 255 THEN 910
600 PRINT "I2C OK"
610 END
900 PRINT "I2C HELD"
905 END
910 PRINT "I2C ERROR"
920 END
