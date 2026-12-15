"""Install uno_kit.py in CIRCUITPY/lib, then copy this example as code.py."""
import board
import time
from uno_kit import DS1307

clock = DS1307(board.I2C())
if not clock.running:
    # Set this to the actual local date and time before commissioning.
    clock.adjust(2026, 12, 15, 12, 0, 0, 3)

while True:
    print(clock.now())
    time.sleep(1)
