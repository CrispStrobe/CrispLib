# SPDX-License-Identifier: MIT
"""ESP32 with MicroPython. Connect the IR LED circuit to GPIO4."""

from esp32 import RMT
from machine import Pin
from time import sleep_ms

from ir_nec import CARRIER_HZ, encode, encode_repeat


def main():
    # 80 MHz divided by 80 gives one microsecond per RMT tick.
    output = RMT(0, pin=Pin(4), clock_div=80, idle_level=False,
                 tx_carrier=(CARRIER_HZ, 33, 1))

    def send(pulses):
        output.write_pulses(tuple(pulses), 1)
        if not output.wait_done(timeout=250):
            raise OSError("NEC pulse transmission timed out")

    try:
        send(encode(0x00, 0x45))
        sleep_ms(43)
        send(encode_repeat())
        sleep_ms(100)
        send(encode(0x1234, 0xa5, extended=True))
    finally:
        output.deinit()
        Pin(4, Pin.OUT, value=0)


main()
