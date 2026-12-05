10 DIM cldata%(1)
20 cldata%(0)=32767:cldata%(1)=-32768
30 cln%=2:clfirst%=0:cllimit%=2:GOSUB 62000
40 PRINT ;clstatus%:PRINT ;cldata%(0):PRINT ;cldata%(1)
50 clkey%=-32768:GOSUB 64000:PRINT ;clindex%:PRINT ;clfound%
60 c%=65535:FOR k%=49 TO 57:c%=FNclcrc16(c%,k%):NEXT:PRINT ;c%
70 PRINT ;FNclprngnext(c%)
80 DIM clhexsrc%(1),clhexdst%(0)
90 clhexlen%=2:clhexcap%=1:clhexsrc%(0)=65:clhexsrc%(1)=102:GOSUB 60000
100 PRINT ;clstatus%:PRINT ;clwritten%:PRINT ;clhexdst%(0)
110 PRINT ;FNcljsonput(0,91):PRINT ;FNcljsonput(1,93)
120 PRINT ;FNcljsontokens(2,clwritten%):PRINT ;FNcljsonfield(0,2)
130 r%=FNcliniput(0,10)
140 r%=FNcliniput(1,120)
150 r%=FNcliniput(2,10)
160 r%=FNcliniput(3,120)
170 r%=FNcliniput(4,61)
180 r%=FNcliniput(5,65)
190 v%=FNclinifield(clwritten%,0):PRINT ;v%:PRINT ;FNclhexpair(v%,70)
200 PRINT ;FNclq8mul(v%,128)
210 r%=FNclb64eput(0,65)
220 FOR i%=0 TO 3:r%=FNclb64put(i%,FNclb64eread(4,i%)):NEXT
230 PRINT ;FNclhexpair(FNclb64read(1,0),70):END
