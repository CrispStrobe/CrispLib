{ SPDX-License-Identifier: MIT }
procedure clcrcstep(var hi, lo: integer; octet: integer; var status: integer);
  extern;
procedure clcrcblock(var hi, lo: integer; var bytes: clcrcdata;
                     length: integer; var status: integer);
  extern;
