{ Generated from abi/bindings/ack-v1.json. SPDX-License-Identifier: MIT }
type clcrcdata = packed array[1..16] of char;
     clhexdata = clcrcdata;
     clinidata = packed array[1..127] of char;
     cljsondata = clinidata;
     clsearchdata = array[0..15] of integer;
     clsortdata = clsearchdata;
