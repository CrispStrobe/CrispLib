# SPDX-License-Identifier: MIT
"""Pico rotary encoder on GP10/GP11 with an active-low switch on GP12."""

import time
from rotary_encoder import DebouncedSwitch, QuadratureEncoder


def report(encoder, switch):
    last = encoder.position
    print("Position", last)
    while True:
        position = encoder.position
        if position != last:
            last = position
            print("Position", position)
        if switch.update():
            print("Pressed" if switch.pressed else "Released")
        time.sleep(0.005)


try:
    from machine import Pin
except ImportError:
    import board
    import digitalio
    import rotaryio
    from supervisor import ticks_ms

    switch_pin = digitalio.DigitalInOut(board.GP12)
    try:
        switch_pin.switch_to_input(pull=digitalio.Pull.UP)
        switch = DebouncedSwitch(lambda: switch_pin.value, ticks_ms,
                                 lambda now, then: (now - then) & ((1 << 29) - 1))
        with rotaryio.IncrementalEncoder(board.GP10, board.GP11, divisor=4) as encoder:
            report(encoder, switch)
    finally:
        switch_pin.deinit()
else:
    a = Pin(10, Pin.IN, Pin.PULL_UP)
    b = Pin(11, Pin.IN, Pin.PULL_UP)
    read_a, read_b = a.value, b.value

    def read_ab():
        return read_a() | (read_b() << 1)

    encoder = QuadratureEncoder(read_ab)
    switch = DebouncedSwitch(Pin(12, Pin.IN, Pin.PULL_UP).value, time.ticks_ms, time.ticks_diff)
    edges = Pin.IRQ_RISING | Pin.IRQ_FALLING
    handler = encoder.capture
    try:
        a.irq(handler, trigger=edges, hard=True)
        b.irq(handler, trigger=edges, hard=True)
        report(encoder, switch)
    finally:
        a.irq(handler=None)
        b.irq(handler=None)
