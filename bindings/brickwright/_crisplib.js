/* SPDX-License-Identifier: MIT */
/* Skulpt builtin module. Python raises ValueError before the Wasm call. */
var $builtinmodule = function () {
    function argument(value, maximum, name) {
        if (!Sk.builtin.checkInt(value) || value instanceof Sk.builtin.bool) {
            throw new Sk.builtin.TypeError(name + " must be an integer");
        }
        var number = Sk.builtin.asnum$(value);
        if (!Number.isInteger(number) || number < 0 || number > maximum) {
            throw new Sk.builtin.ValueError(name + " is out of range");
        }
        return number;
    }
    return {
        crc16_byte: new Sk.builtin.func(function (state, octet) {
            Sk.builtin.pyCheckArgsLen("crc16_byte", arguments.length, 2, 2);
            return new Sk.builtin.int_(self.crispLib.crc16Byte(
                argument(state, 65535, "state"), argument(octet, 255, "octet")));
        })
    };
};
