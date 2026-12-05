/* SPDX-License-Identifier: MIT */
/* Skulpt builtin module. Python raises ValueError before the Wasm call. */
var $builtinmodule = function () {
    function argument(value, maximum, name, minimum) {
        if (minimum === undefined) minimum = 0;
        if (!Sk.builtin.checkInt(value) || value instanceof Sk.builtin.bool) {
            throw new Sk.builtin.TypeError(name + " must be an integer");
        }
        var number = Sk.builtin.asnum$(value);
        if (!Number.isInteger(number) || number < minimum || number > maximum) {
            throw new Sk.builtin.ValueError(name + " is out of range");
        }
        return number;
    }
    return {
        lower_bound_i16: new Sk.builtin.func(function (values, key) {
            Sk.builtin.pyCheckArgsLen("lower_bound_i16", arguments.length, 2, 2);
            var target = argument(key, 32767, "key", -32768);
            if (!(values instanceof Sk.builtin.list) && !(values instanceof Sk.builtin.tuple)) {
                throw new Sk.builtin.TypeError("values must be a list or tuple");
            }
            if (values.v.length > 32767) throw new Sk.builtin.ValueError("too many elements");
            var numbers = values.v.map(function (v) { return argument(v, 32767, "element", -32768); });
            var result = self.crispLib.lowerBoundI16(numbers, target);
            return new Sk.builtin.tuple([new Sk.builtin.int_(result.position),
                result.found ? Sk.builtin.bool.true$ : Sk.builtin.bool.false$]);
        }),
        crc16_byte: new Sk.builtin.func(function (state, octet) {
            Sk.builtin.pyCheckArgsLen("crc16_byte", arguments.length, 2, 2);
            return new Sk.builtin.int_(self.crispLib.crc16Byte(
                argument(state, 65535, "state"), argument(octet, 255, "octet")));
        })
    };
};
