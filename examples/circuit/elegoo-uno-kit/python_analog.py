"""Kit joystick on GP26/GP27, thermistor divider on GP28, switch on GP2."""
import sys
import time
from analog_kit import joystick_axis, ntc_temperature

if sys.implementation.name == "circuitpython":
    import analogio
    import board
    import digitalio

    x = analogio.AnalogIn(board.GP26)
    y = analogio.AnalogIn(board.GP27)
    ntc = analogio.AnalogIn(board.GP28)
    switch = digitalio.DigitalInOut(board.GP2)
    switch.switch_to_input(pull=digitalio.Pull.UP)

    def read(device):
        return device.value >> 6

    def pressed():
        return not switch.value
else:
    from machine import ADC, Pin

    x, y, ntc = ADC(26), ADC(27), ADC(28)
    switch = Pin(2, Pin.IN, Pin.PULL_UP)

    def read(device):
        return device.read_u16() >> 6

    def pressed():
        return not switch.value()

while True:
    temperature = ntc_temperature(read(ntc))
    print(joystick_axis(read(x)), joystick_axis(read(y)), pressed(),
          "out of range" if temperature is None else temperature / 10)
    time.sleep(0.25)
