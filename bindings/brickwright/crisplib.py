# SPDX-License-Identifier: MIT
from _crisplib import base64_decode_into, base64_encode, bcd_decode, ceil_div, crc8_update, crc16_byte, date_valid, days_in_month, gcd, hex_decode_into, hex_encode, ini_lookup, isqrt, json_token_field, json_tokens, lower_bound_i16, popcount16, prng_next, q8_mul_sat, sort_i16


def crc16(data, state=65535):
    """Return CRC-16/CCITT-FALSE for an iterable of octets."""
    if isinstance(state, bool) or not isinstance(state, int):
        raise TypeError("state must be an integer")
    if state < 0 or state > 65535:
        raise ValueError("state is out of range")
    for octet in data:
        state = crc16_byte(state, octet)
    return state
