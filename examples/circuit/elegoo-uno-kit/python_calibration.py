# SPDX-License-Identifier: MIT
"""Use the photoresistor on GP26 and water output on GP27 on a Pico."""

import time
from analog_kit import Photoresistor, WaterLevel

try:
    from machine import ADC, Pin
except ImportError:
    import analogio
    import board

    light_adc = analogio.AnalogIn(board.GP26)
    water_adc = analogio.AnalogIn(board.GP27)

    def reader(adc):
        return lambda: adc.value >> 6
else:
    light_adc = ADC(Pin(26))
    water_adc = ADC(Pin(27))

    def reader(adc):
        return lambda: adc.read_u16() >> 6

light = Photoresistor(reader(light_adc))
water = WaterLevel(reader(water_adc))
# Replace these example pairs with (ADC, lux) and (ADC, mm) from your bench.
light.calibrate((100, 0), (300, 100), (700, 1100))
water.calibrate((80, 0), (210, 20), (440, 40))

while True:
    light_raw, water_raw = light.raw(), water.raw()
    print(light_raw, water_raw)
    print(light.lux(light_raw), water.millimeters(water_raw))
    time.sleep(0.5)
