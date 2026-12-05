56000 REM CrispLib Base64 decoding. SPDX-License-Identifier: MIT
56010 DEF FNclb64put(i,b)
56020 LOCAL a%,v%,r%:PROCclb64start
56030 a%=FNclb64arg(i):v%=FNclb64arg(b)
56040 SYS "cl_basic_sys_base64",1,a%,v% TO r%
56050 =r%
56060 DEF FNclb64read(c,f)
56070 LOCAL a%,v%,r%:PROCclb64start
56080 a%=FNclb64arg(c):v%=FNclb64arg(f)
56090 SYS "cl_basic_sys_base64",0,a%,v% TO r%
56100 =r%
56110 DEF FNclb64arg(x)
56120 IF x< -1 OR x>255 OR x<>INT(x) THEN =257
56130 =x+1
56140 DEF PROCclb64start
56150 clb64started%=clb64started%
56160 IF clb64started%=0 THEN SYS "cl_basic_sys_base64",2,0,0:clb64started%=1
56170 ENDPROC
