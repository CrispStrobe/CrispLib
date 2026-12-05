10 DIM cldata%(3)
20 cldata%(0)=8:cldata%(1)=7:cldata%(2)=-32768:cldata%(3)=-2
30 cln%=4:clfirst%=1:cllimit%=3:GOSUB 62000
40 PRINT ;clstatus%
50 FOR k%=0 TO 3:PRINT ;cldata%(k%):NEXT
60 cldata%(3)=40000:GOSUB 62000
70 PRINT ;clstatus%
80 PRINT ;cldata%(3)
90 clfirst%=-1:GOSUB 62000:PRINT ;clstatus%
100 clfirst%=3:cllimit%=2:GOSUB 62000:PRINT ;clstatus%
110 cln%=5:clfirst%=0:cllimit%=3:GOSUB 62000:PRINT ;clstatus%
120 cln%=4:cldata%(3)=-2:clfirst%=1:cllimit%=-32768:GOSUB 62000
130 PRINT ;clstatus%:PRINT ;cldata%(3)
140 END
