64000 REM CrispLib signed 16-bit lower_bound. SPDX-License-Identifier: MIT
64010 clindex%=-1:clfound%=0
64020 IF cln%<0 OR cln%>32767 THEN RETURN
64030 IF clkey%< -32768 OR clkey%>32767 THEN RETURN
64040 IF cln%=0 THEN clindex%=0:RETURN
64050 IF cln%-1>DIM(cldata%(),1) THEN RETURN
64060 cllo%=0:clhi%=cln%
64070 WHILE cllo%<clhi%
64080 GOSUB 64500
64090 clsample%=cldata%(clmid%)
64100 IF clsample%< -32768 OR clsample%>32767 THEN RETURN
64110 GOSUB 64600
64120 ENDWHILE
64130 IF cllo%<cln% THEN
64140 clsample%=cldata%(cllo%)
64150 IF clsample%< -32768 OR clsample%>32767 THEN RETURN
64160 IF clsample%=clkey% THEN clfound%=1
64170 ENDIF
64180 clindex%=cllo%:RETURN
