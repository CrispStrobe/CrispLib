DEF FNclcrc16(state,octet)
LOCAL s%,b%,r%
IF state<0 OR state>65535 OR octet<0 OR octet>255 THEN =-1
IF state<>INT(state) OR octet<>INT(octet) THEN =-1
s%=state:b%=octet
SYS "cl_basic_sys_crc16",s%,b% TO r%
=r%
