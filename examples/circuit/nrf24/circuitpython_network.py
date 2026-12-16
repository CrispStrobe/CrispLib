# SPDX-License-Identifier: MIT
"""Run the RF24 Gallery packet queue on a CircuitPython Raspberry Pi Pico."""

from time import sleep

import board
from busio import SPI
from digitalio import DigitalInOut

from micropython_network import run
from nrf24_circuitpython import open_radio

RECEIVER = False  # True on the board started first


def main():
    with SPI(board.GP18, MOSI=board.GP19, MISO=board.GP16) as spi:
        with DigitalInOut(board.GP17) as csn, DigitalInOut(board.GP20) as ce:
            radio = open_radio(spi, csn, ce, channel=76, auto_ack=True)
            run(radio, RECEIVER, lambda ms: sleep(ms / 1000))


if __name__ == "__main__":
    main()
