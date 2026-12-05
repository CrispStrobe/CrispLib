{ Generated from abi/bindings/ack-v1.json. SPDX-License-Identifier: MIT }
procedure clcrcstep(var hi: integer;
    var lo: integer;
    octet: integer;
    var status: integer); extern;
procedure clcrcblock(var hi: integer;
    var lo: integer;
    var bytes: clcrcdata;
    length: integer;
    var status: integer); extern;
