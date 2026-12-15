10 REM Circuit provider. GPIO 4/5 control one isolated switch pair.
20 r%=FNclcircuit(1,4,1,0,0):r%=FNclcircuit(1,5,1,0,0)
30 r%=FNclcircuit(2,5,0,0,0):r%=FNclcircuit(2,4,1,0,0)
40 r%=FNclcircuit(4,300,0,0,0)
50 r%=FNclcircuit(2,4,0,0,0)
