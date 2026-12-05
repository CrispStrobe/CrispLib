10 DIM clhexsrc%(5),clhexdst%(3)
20 clhexsrc%(0)=48:clhexsrc%(1)=48:clhexsrc%(2)=97:clhexsrc%(3)=70:clhexsrc%(4)=102:clhexsrc%(5)=102
30 clhexlen%=6:clhexcap%=3:clhexdst%(3)=77:GOSUB 60000
40 PRINT ;clstatus%:PRINT ;clwritten%:PRINT ;clhexdst%(0):PRINT ;clhexdst%(1):PRINT ;clhexdst%(2):PRINT ;clhexdst%(3)
50 clhexcap%=2:GOSUB 60000:PRINT ;clstatus%:PRINT ;clwritten%
60 clhexsrc%(0)=48:clhexsrc%(1)=49:clhexsrc%(5)=103:GOSUB 60000
70 PRINT ;clstatus%:PRINT ;clwritten%:PRINT ;clhexdst%(0):PRINT ;clhexdst%(3)
80 clhexlen%=7:GOSUB 60000:PRINT ;clstatus%
90 clhexlen%=0:clhexcap%=5:GOSUB 60000:PRINT ;clstatus%
100 END
