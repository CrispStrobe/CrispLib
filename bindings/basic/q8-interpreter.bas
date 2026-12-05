57200 REM CrispLib Q8.8 raw multiplication. SPDX-License-Identifier: MIT
57210 DEF FNclq8mul(a,b)
57220 LOCAL x%,y%,r%
57230 IF a< -32768 OR a>32767 OR a<>INT(a) THEN ERROR 20,"Q8.8 requires signed 16-bit integers"
57240 IF b< -32768 OR b>32767 OR b<>INT(b) THEN ERROR 20,"Q8.8 requires signed 16-bit integers"
57250 x%=a+32768:y%=b+32768
57260 SYS "cl_basic_sys_q8_mul",x%,y% TO r%
57270 =r%
