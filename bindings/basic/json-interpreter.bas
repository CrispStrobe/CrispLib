58000 REM Native interpreter byte input. SPDX-License-Identifier: MIT
58010 DEF FNcljsonput(i,b)
58020 LOCAL a%,v%,r%:PROCcljsonstart
58030 a%=FNcljsonarg(i):v%=FNcljsonarg(b)
58040 SYS "cl_basic_sys_json",1,a%,v% TO r%
58050 =r%
58060 DEF FNcljsontokens(n,c)
58070 LOCAL a%,v%,r%:PROCcljsonstart
58080 a%=FNcljsonarg(n):v%=FNcljsonarg(c)
58090 SYS "cl_basic_sys_json",0,a%,v% TO r%
58100 =r%
58110 DEF FNcljsonarg(x)
58120 IF x<0 OR x>255 OR x<>INT(x) THEN =-1
58130 =x
58140 DEF FNcljsonfield(i,f)
58150 LOCAL a%,v%,r%:PROCcljsonstart
58160 a%=FNcljsonarg(i):v%=FNcljsonarg(f)
58170 SYS "cl_basic_sys_json",2,a%,v% TO r%
58180 =r%
58190 DEF PROCcljsonstart
58195 cljsonstarted%=cljsonstarted%
58200 IF cljsonstarted%=0 THEN SYS "cl_basic_sys_json",3,0,0:cljsonstarted%=1
58210 ENDPROC
