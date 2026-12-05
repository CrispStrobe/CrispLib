10 DIM cldata%(5)
20 cldata%(0)=-32768:cldata%(1)=-3:cldata%(2)=-3
30 cldata%(3)=0:cldata%(4)=6:cldata%(5)=32767
40 cln%=6:clkey%=-32768:GOSUB 500
50 clkey%=-3:GOSUB 500
60 clkey%=1:GOSUB 500
70 clkey%=32767:GOSUB 500
80 cln%=0:GOSUB 500
90 cln%=5:GOSUB 500
100 cln%=7:GOSUB 500
110 cln%=-1:GOSUB 500
120 cln%=1:clkey%=32768:GOSUB 500
130 END
500 GOSUB 64000
510 PRINT ;clindex%;",";clfound%
520 RETURN
