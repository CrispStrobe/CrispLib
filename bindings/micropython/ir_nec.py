# SPDX-License-Identifier: MIT
"""NEC mark/space encoding for MicroPython and CircuitPython."""

from array import array

CARRIER_HZ = 38000


def encode(address, command, extended=False):
    """Return mark/space durations in microseconds, beginning with a mark."""
    if not isinstance(address, int) or not 0 <= address <= (65535 if extended else 255):
        raise ValueError("NEC address is out of range")
    if not isinstance(command, int) or not 0 <= command <= 255:
        raise ValueError("NEC command must be an octet")
    low = address & 255
    inverse = low ^ 255
    high = address >> 8 if extended else inverse
    if extended and high == inverse:
        raise ValueError("extended address encodes a standard NEC frame")

    pulses = array("H", [9000, 4500])
    for octet in (low, high, command, command ^ 255):
        for bit in range(8):
            pulses.append(560)
            pulses.append(1690 if (octet >> bit) & 1 else 560)
    pulses.append(560)
    return pulses


def encode_repeat():
    """Return the short hold-repeat frame. Schedule about 110 ms start to start."""
    return array("H", [9000, 2250, 560])


def carrier_words(pulses):
    """Pack a one-third duty carrier into 32-bit words, most significant bit first.

    Clock the bits at three times CARRIER_HZ. Each mark period is 100, and
    each space period is 000. The final zero word keeps the output idle.
    """
    periods = []
    for duration in pulses:
        count = (duration * CARRIER_HZ + 500000) // 1000000
        if count < 1:
            raise ValueError("pulse shorter than one carrier period")
        periods.append(count)
    if not periods:
        raise ValueError("empty pulse sequence")

    bits = 3 * sum(periods)
    words = array("I", [0] * ((bits + 31) // 32 + 1))
    offset = 0
    for index, count in enumerate(periods):
        end = offset + 3 * count
        if index % 2 == 0:
            for bit in range(offset, end, 3):
                words[bit // 32] |= 1 << (31 - bit % 32)
        offset = end
    return words
