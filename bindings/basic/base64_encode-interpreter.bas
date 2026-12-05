55000 REM CrispLib Base64 encoding. SPDX-License-Identifier: MIT
55010 DEF FNclb64eput(i,b)
55020 LOCAL a%,v%,r%:PROCclb64estart
55030 a%=FNclb64earg(i):v%=FNclb64earg(b)
55040 SYS "cl_basic_sys_base64_encode",1,a%,v% TO r%
55050 =r%
55060 DEF FNclb64eread(c,f)
55070 LOCAL a%,v%,r%:PROCclb64estart
55080 a%=FNclb64earg(c):v%=FNclb64earg(f)
55090 SYS "cl_basic_sys_base64_encode",0,a%,v% TO r%
55100 =r%
55110 DEF FNclb64earg(x)
55120 IF x< -1 OR x>255 OR x<>INT(x) THEN =257
55130 =x+1
55140 DEF PROCclb64estart
55150 clb64estarted%=clb64estarted%
55160 IF clb64estarted%=0 THEN SYS "cl_basic_sys_base64_encode",2,0,0:clb64estarted%=1
55170 ENDPROC
