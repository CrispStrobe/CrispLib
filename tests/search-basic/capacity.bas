10 DIM cldata%(0)
20 cln%=32768:clkey%=0:GOSUB 500
30 cln%=1:cldata%(0)=-32769:GOSUB 500
40 cldata%(0)=32768:GOSUB 500
50 cldata%(0)=0:clkey%=-32769:GOSUB 500
60 cln%=0:clkey%=0:GOSUB 500
70 END
500 GOSUB 64000
510 PRINT ;clindex%;",";clfound%
520 RETURN
