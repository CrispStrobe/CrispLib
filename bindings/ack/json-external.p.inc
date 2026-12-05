{ Generated from abi/bindings/ack-v1.json. SPDX-License-Identifier: MIT }
procedure cljsontokens(var source: cljsondata;
    length: integer;
    capacity: integer;
    var result: integer); extern;
procedure cljsontokenfield(var source: cljsondata;
    length: integer;
    tokenindex: integer;
    field: integer;
    var result: integer); extern;
