c%=65535
PRINT ;c%
FOR i%=49 TO 57
c%=FNclcrc16(c%,i%)
NEXT
PRINT ;c%
c%=FNclcrc16(65535,0)
c%=FNclcrc16(c%,128)
PRINT ;FNclcrc16(c%,255)
PRINT ;FNclcrc16(65536,0)
PRINT ;FNclcrc16(0,-1)
PRINT ;FNclcrc16(0,256)
END
