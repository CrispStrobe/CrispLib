# SPDX-License-Identifier: MIT
"""Drive two MAX7219 panels from Pico SPI0 through 5 V logic buffers."""

import time
from max7219 import Max7219Matrix


def show(matrix):
    matrix.begin()
    matrix.row(0, 0x80)
    matrix.row(0, 0x08, device=1)
    matrix.pixel(0, 1, device=1)
    matrix.brightness(2, device=1)
    matrix.sleep(True, device=1)
    time.sleep(0.5)
    matrix.sleep(False, device=1)


try:
    from machine import Pin, SPI
except ImportError:
    import board
    import busio
    import digitalio

    spi = busio.SPI(board.GP18, MOSI=board.GP19)
    load = digitalio.DigitalInOut(board.GP17)
    load.switch_to_output(value=True)

    def select(high):
        load.value = high

    if not spi.try_lock():
        raise RuntimeError("SPI0 is busy")
    try:
        spi.configure(baudrate=1000000, polarity=0, phase=0)
        show(Max7219Matrix(spi.write, select, devices=2))
    finally:
        spi.unlock()
else:
    spi = SPI(0, baudrate=1000000, polarity=0, phase=0,
              sck=Pin(18), mosi=Pin(19), miso=Pin(16))
    load = Pin(17, Pin.OUT, value=1)
    show(Max7219Matrix(spi.write, load.value, devices=2))
