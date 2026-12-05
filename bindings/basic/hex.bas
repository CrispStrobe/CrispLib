60000 REM Decode clhexsrc%() to clhexdst%(). SPDX-License-Identifier: MIT
60010 clstatus%=1:clwritten%=0
60020 IF clhexlen%<0 OR clhexlen%>32767 OR clhexcap%<0 OR clhexcap%>32767 THEN RETURN
60030 IF clhexlen%-1>DIM(clhexsrc%(),1) OR clhexcap%-1>DIM(clhexdst%(),1) THEN RETURN
60040 IF clhexlen% MOD 2<>0 THEN RETURN
60050 clhexn%=clhexlen% DIV 2:clhexi%=0
60060 WHILE clhexi%<clhexn%
60070 IF FNclhexpair(clhexsrc%(2*clhexi%),clhexsrc%(2*clhexi%+1))<0 THEN RETURN
60080 clhexi%=clhexi%+1
60090 ENDWHILE
60100 IF clhexn%>clhexcap% THEN clstatus%=2:RETURN
60110 clhexi%=0
60120 WHILE clhexi%<clhexn%
60130 clhexdst%(clhexi%)=FNclhexpair(clhexsrc%(2*clhexi%),clhexsrc%(2*clhexi%+1))
60140 clhexi%=clhexi%+1
60150 ENDWHILE
60160 clwritten%=clhexn%:clstatus%=0:RETURN
