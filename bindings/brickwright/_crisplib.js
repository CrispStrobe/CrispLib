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
    function binaryIntegerFunction(name, operation) {
        return new Sk.builtin.func(function (a, b) {
            Sk.builtin.pyCheckArgsLen(name, arguments.length, 2, 2);
            if (!Sk.builtin.checkInt(a) || a instanceof Sk.builtin.bool ||
                !Sk.builtin.checkInt(b) || b instanceof Sk.builtin.bool) {
                throw new Sk.builtin.TypeError(name + " requires two integers");
            }
            // Skulpt represents very large integers as decimal strings here.
            var left = Sk.builtin.asnum$(a);
            var right = Sk.builtin.asnum$(b);
            if (!Number.isInteger(left) || !Number.isInteger(right)) return new Sk.builtin.int_(-1);
            return new Sk.builtin.int_(operation(left, right));
        });
    }
    function dateInteger(value) {
        if (!Sk.builtin.checkInt(value) || value instanceof Sk.builtin.bool) {
            throw new Sk.builtin.TypeError("calendar arguments must be integers");
        }
        // Large Skulpt integers are returned as decimal strings. Zero is outside every date field.
        var number = Sk.builtin.asnum$(value);
        return Number.isInteger(number) ? number : 0;
    }
    function byteDecoder(name, decode, maximum, groupChars, groupBytes) {
        return new Sk.builtin.func(function (source, output) {
            Sk.builtin.pyCheckArgsLen(name, arguments.length, 2, 2);
            if (!(source instanceof Sk.builtin.str) || !(output instanceof Sk.builtin.list)) {
                throw new Sk.builtin.TypeError(name + " requires a string and a mutable list");
            }
            if (source.v.length > maximum) throw new Sk.builtin.ValueError("source is too long");
            var bytes = new Uint8Array(Math.min(output.v.length, Math.floor(source.v.length / groupChars) * groupBytes));
            var written;
            try {
                written = decode(source.v, bytes);
            } catch (error) {
                if (error instanceof SyntaxError || error instanceof RangeError) {
                    throw new Sk.builtin.ValueError(error.message);
                }
                throw error;
            }
            for (var i = 0; i < written; ++i) output.v[i] = new Sk.builtin.int_(bytes[i]);
            return new Sk.builtin.int_(written);
        });
    }
    function byteEncoder(name, encode, maximum) {
        return new Sk.builtin.func(function (source) {
            Sk.builtin.pyCheckArgsLen(name, arguments.length, 1, 1);
            if (!(source instanceof Sk.builtin.bytes) && !(source instanceof Sk.builtin.list) &&
                !(source instanceof Sk.builtin.tuple)) {
                throw new Sk.builtin.TypeError(name + " requires bytes, a list or a tuple");
            }
            if (source.v.length > maximum) throw new Sk.builtin.ValueError("source is too long");
            var octets = source instanceof Sk.builtin.bytes ? source.v :
                Uint8Array.from(source.v, function (v) { return argument(v, 255, "octet"); });
            return new Sk.builtin.str(encode(octets));
        });
    }
    function crc16(data, state) {
        argument(state, 65535, "state");
        return Sk.misceval.iterFor(Sk.abstr.iter(data), function (octet, previous) {
            return new Sk.builtin.int_(self.crispLib.crc16Byte(
                Sk.builtin.asnum$(previous), argument(octet, 255, "octet")));
        }, state);
    }
    crc16.co_varnames = ["data", "state"];
    crc16.$defaults = [new Sk.builtin.int_(65535)];
    crc16.co_docstring = new Sk.builtin.str("Return CRC-16/CCITT-FALSE for an iterable of octets.");
    return {
        bcd_decode: new Sk.builtin.func(function (value) {
            Sk.builtin.pyCheckArgsLen("bcd_decode", arguments.length, 1, 1);
            if (!Sk.builtin.checkInt(value) || value instanceof Sk.builtin.bool) {
                throw new Sk.builtin.TypeError("value must be an integer");
            }
            var number = Sk.builtin.asnum$(value);
            // Skulpt represents very large integers as decimal strings.
            return new Sk.builtin.int_(Number.isInteger(number) ? self.crispLib.bcdDecode(number) : -1);
        }),
        crc8_update: new Sk.builtin.func(function (state, octet) {
            Sk.builtin.pyCheckArgsLen("crc8_update", arguments.length, 2, 2);
            if (!Sk.builtin.checkInt(state) || state instanceof Sk.builtin.bool ||
                !Sk.builtin.checkInt(octet) || octet instanceof Sk.builtin.bool) {
                throw new Sk.builtin.TypeError("state and octet must be integers");
            }
            var previous = Sk.builtin.asnum$(state);
            var byte = Sk.builtin.asnum$(octet);
            // Skulpt renders large Python integers as decimal strings.
            if (!Number.isInteger(previous) || !Number.isInteger(byte)) return new Sk.builtin.int_(-1);
            return new Sk.builtin.int_(self.crispLib.crc8Update(previous, byte));
        }),
        days_in_month: new Sk.builtin.func(function (year, month) {
            Sk.builtin.pyCheckArgsLen("days_in_month", arguments.length, 2, 2);
            return new Sk.builtin.int_(self.crispLib.daysInMonth(dateInteger(year), dateInteger(month)));
        }),
        date_valid: new Sk.builtin.func(function (year, month, day) {
            Sk.builtin.pyCheckArgsLen("date_valid", arguments.length, 3, 3);
            return new Sk.builtin.int_(self.crispLib.dateValid(dateInteger(year), dateInteger(month), dateInteger(day)));
        }),
        crc16: new Sk.builtin.func(crc16),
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
        sort_i16: new Sk.builtin.func(function (values, first, limit) {
            Sk.builtin.pyCheckArgsLen("sort_i16", arguments.length, 3, 3);
            if (!(values instanceof Sk.builtin.list)) {
                throw new Sk.builtin.TypeError("values must be a list");
            }
            var length = values.v.length;
            if (length > 32767) throw new Sk.builtin.ValueError("too many elements");
            var start = argument(first, length, "first");
            var end = argument(limit, length, "limit", start);
            var numbers = new Int16Array(length);
            for (var i = 0; i < length; ++i) {
                numbers[i] = argument(values.v[i], 32767, "element", -32768);
            }
            self.crispLib.sortI16(numbers, start, end);
            if (end - start > 1) {
                for (var j = start; j < end; ++j) values.v[j] = new Sk.builtin.int_(numbers[j]);
            }
            return Sk.builtin.none.none$;
        }),
        ini_lookup: new Sk.builtin.func(function (document, section, key, capacity) {
            Sk.builtin.pyCheckArgsLen("ini_lookup", arguments.length, 3, 4);
            if (!(document instanceof Sk.builtin.str) || !(section instanceof Sk.builtin.str) ||
                !(key instanceof Sk.builtin.str) || (capacity !== undefined &&
                (!Sk.builtin.checkInt(capacity) || capacity instanceof Sk.builtin.bool))) {
                throw new Sk.builtin.TypeError("ini_lookup requires three strings and an integer capacity");
            }
            var count = capacity === undefined ? 127 : Sk.builtin.asnum$(capacity);
            if (!Number.isInteger(count)) return new Sk.builtin.int_(-4);
            var result = self.crispLib.iniLookup(document.v, section.v, key.v, count);
            return typeof result === "string" ? new Sk.builtin.str(result) : new Sk.builtin.int_(result);
        }),
        json_tokens: new Sk.builtin.func(function (text, capacity) {
            Sk.builtin.pyCheckArgsLen("json_tokens", arguments.length, 2, 2);
            if (!(text instanceof Sk.builtin.str) || !Sk.builtin.checkInt(capacity) ||
                capacity instanceof Sk.builtin.bool) {
                throw new Sk.builtin.TypeError("json_tokens requires a string and an integer capacity");
            }
            // Skulpt represents integers outside the JS safe range as decimal strings.
            var count = Sk.builtin.asnum$(capacity);
            return new Sk.builtin.int_(Number.isInteger(count) ? self.crispLib.jsonTokens(text.v, count) : -4);
        }),
        json_token_field: new Sk.builtin.func(function (text, index, field) {
            Sk.builtin.pyCheckArgsLen("json_token_field", arguments.length, 3, 3);
            if (!(text instanceof Sk.builtin.str) || !Sk.builtin.checkInt(index) ||
                index instanceof Sk.builtin.bool || !Sk.builtin.checkInt(field) ||
                field instanceof Sk.builtin.bool) {
                throw new Sk.builtin.TypeError("json_token_field requires a string and integer index and field");
            }
            var i = Sk.builtin.asnum$(index);
            var f = Sk.builtin.asnum$(field);
            if (!Number.isInteger(i) || !Number.isInteger(f)) return new Sk.builtin.int_(-4);
            return new Sk.builtin.int_(self.crispLib.jsonTokenField(text.v, i, f));
        }),
        hex_decode_into: byteDecoder("hex_decode_into", self.crispLib.hexDecodeInto, 65534, 2, 1),
        hex_encode: byteEncoder("hex_encode", self.crispLib.hexEncode, 32767),
        base64_encode: byteEncoder("base64_encode", self.crispLib.base64Encode, 49149),
        base64_decode_into: byteDecoder("base64_decode_into", self.crispLib.base64DecodeInto, 65532, 4, 3),
        q8_mul_sat: new Sk.builtin.func(function (a, b) {
            Sk.builtin.pyCheckArgsLen("q8_mul_sat", arguments.length, 2, 2);
            return new Sk.builtin.int_(self.crispLib.q8MulSat(
                argument(a, 32767, "a", -32768), argument(b, 32767, "b", -32768)));
        }),
        isqrt: new Sk.builtin.func(function (value) {
            Sk.builtin.pyCheckArgsLen("isqrt", arguments.length, 1, 1);
            if (!Sk.builtin.checkInt(value) || value instanceof Sk.builtin.bool) {
                throw new Sk.builtin.TypeError("isqrt requires an integer");
            }
            // Skulpt returns a decimal string for integers beyond the safe Number range.
            var number = Sk.builtin.asnum$(value);
            return new Sk.builtin.int_(Number.isInteger(number) ? self.crispLib.isqrt(number) : -1);
        }),
        gcd: binaryIntegerFunction("gcd", self.crispLib.gcd),
        ceil_div: binaryIntegerFunction("ceil_div", self.crispLib.ceilDiv),
        popcount16: new Sk.builtin.func(function (high, low) {
            Sk.builtin.pyCheckArgsLen("popcount16", arguments.length, 2, 2);
            if (!Sk.builtin.checkInt(high) || high instanceof Sk.builtin.bool ||
                !Sk.builtin.checkInt(low) || low instanceof Sk.builtin.bool) {
                throw new Sk.builtin.TypeError("popcount16 requires two integer octets");
            }
            // Skulpt returns decimal strings for integers outside the safe Number range.
            var hi = Sk.builtin.asnum$(high);
            var lo = Sk.builtin.asnum$(low);
            if (!Number.isInteger(hi) || !Number.isInteger(lo)) return new Sk.builtin.int_(-1);
            return new Sk.builtin.int_(self.crispLib.popcount16(hi, lo));
        }),
        prng_next: new Sk.builtin.func(function (state) {
            Sk.builtin.pyCheckArgsLen("prng_next", arguments.length, 1, 1);
            if (!Sk.builtin.checkInt(state) || state instanceof Sk.builtin.bool) {
                throw new Sk.builtin.TypeError("state must be an integer");
            }
            // Skulpt returns a decimal string for integers beyond the safe Number range.
            var value = Sk.builtin.asnum$(state);
            return new Sk.builtin.int_(Number.isInteger(value) ? self.crispLib.prngNext(value) : 0);
        }),
        crc16_byte: new Sk.builtin.func(function (state, octet) {
            Sk.builtin.pyCheckArgsLen("crc16_byte", arguments.length, 2, 2);
            return new Sk.builtin.int_(self.crispLib.crc16Byte(
                argument(state, 65535, "state"), argument(octet, 255, "octet")));
        })
    };
};
