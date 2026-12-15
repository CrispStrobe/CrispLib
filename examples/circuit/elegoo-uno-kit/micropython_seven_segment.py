"""Pico GP8 data, GP10 clock, GP9 latch and GP2–GP5 digit transistor inputs."""
from time import ticks_diff, ticks_ms
from uno_kit import SevenSegment4, ShiftRegister595

display = SevenSegment4(ShiftRegister595(8, 10, 9), (2, 3, 4, 5))
display.brightness(80)
start = ticks_ms()
updated = start
try:
    while True:
        display.refresh()
        now = ticks_ms()
        if ticks_diff(now, updated) >= 100:
            updated = now
            display.set_number((ticks_diff(now, start) // 100) % 10000, decimals=1)
finally:
    display.clear()
