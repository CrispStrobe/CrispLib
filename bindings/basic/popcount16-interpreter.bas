54700 REM Population count of two octets. SPDX-License-Identifier: MIT
54710 DEF FNclpopcount16(high,low)
54720 LOCAL bits%
54730 IF high<0 OR high>255 OR low<0 OR low>255 THEN =-1
54740 IF high<>INT(high) OR low<>INT(low) THEN =-1
54750 SYS "cl_basic_sys_popcount16",INT(high),INT(low) TO bits%
54760 =bits%
