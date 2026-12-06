{ Generated from abi/bindings/ack-v1.json. SPDX-License-Identifier: MIT }
type clb64data = packed array[1..16] of char;
     clb64encdata = clb64data;
     clcrcdata = clb64data;
     clhexdata = clb64data;
     clhexencdata = clb64data;
     clinidata = packed array[1..127] of char;
     cljsondata = clinidata;
     clsearchdata = array[0..15] of integer;
     clsortdata = clsearchdata;
