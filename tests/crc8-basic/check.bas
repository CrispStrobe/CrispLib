10 state%=0
20 FOR octet%=49 TO 57:state%=FNclcrc8(state%,octet%):NEXT
30 PRINT ;state%
40 PRINT ;FNclcrc8(0,0)
50 PRINT ;FNclcrc8(256,0)
60 PRINT ;FNclcrc8(0,-1)
70 END
