55400 REM CrispLib CRC-8/SMBUS byte update. SPDX-License-Identifier: MIT
55410 DEF FNclcrc8(state,octet)
55420 LOCAL result%
55430 IF state<0 OR state>255 OR octet<0 OR octet>255 THEN =-1
55440 IF state<>INT(state) OR octet<>INT(octet) THEN =-1
55450 SYS "cl_basic_sys_crc8",INT(state),INT(octet) TO result%
55460 =result%
