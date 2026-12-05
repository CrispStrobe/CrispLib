10 DIM cldata%(1)
20 cldata%(0)=32767:cldata%(1)=-32768
30 cln%=2:clfirst%=0:cllimit%=2:GOSUB 62000
40 PRINT ;clstatus%:PRINT ;cldata%(0):PRINT ;cldata%(1)
50 clkey%=-32768:GOSUB 64000:PRINT ;clindex%:PRINT ;clfound%
60 c%=65535:FOR k%=49 TO 57:c%=FNclcrc16(c%,k%):NEXT:PRINT ;c%
70 END
