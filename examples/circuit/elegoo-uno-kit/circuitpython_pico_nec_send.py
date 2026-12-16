# SPDX-License-Identifier: MIT
"""Pico with CircuitPython. Connect the IR LED circuit to GP3."""

import time

import board
import pulseio

from ir_nec import CARRIER_HZ, encode, encode_repeat


def main():
    output = pulseio.PulseOut(board.GP3, frequency=CARRIER_HZ, duty_cycle=65535 // 3)
    try:
        output.send(encode(0x00, 0x45))
        time.sleep(0.043)
        output.send(encode_repeat())
        time.sleep(0.100)
        output.send(encode(0x1234, 0xa5, extended=True))
    finally:
        output.deinit()


main()
