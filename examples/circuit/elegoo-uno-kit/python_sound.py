"""Pico GP26/GP3 with level-safe AO/DO. Copy sound.py to the board first."""

import sys
import time

from sound import END, START, WAIT, Sound

if sys.implementation.name == "circuitpython":
    import analogio
    import board
    import digitalio

    analog = analogio.AnalogIn(board.GP26)
    comparator = digitalio.DigitalInOut(board.GP3)
    comparator.direction = digitalio.Direction.INPUT

    def read_analog():
        return analog.value

    def read_comparator():
        return comparator.value
else:
    from machine import ADC, Pin

    read_analog = ADC(Pin(26)).read_u16
    read_comparator = Pin(3, Pin.IN).value

sound = Sound(read_analog, read_comparator, samples=16, trigger=4096, release=1024)
last_report = time.monotonic() if hasattr(time, "monotonic") else time.ticks_ms()
while True:
    event = sound.sample()
    if event == WAIT:
        continue
    if hasattr(time, "monotonic"):
        now = time.monotonic()
        elapsed_ms = 1000 * (now - last_report)
    else:
        now = time.ticks_ms()
        elapsed_ms = time.ticks_diff(now, last_report)
    if event in (START, END) or elapsed_ms >= 100:
        last_report = now
        print("peak ADC counts:", sound.peak, "| AO alarm:", sound.active,
              "| DO:", sound.comparator())
