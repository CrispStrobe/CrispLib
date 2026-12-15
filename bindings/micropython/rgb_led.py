# SPDX-License-Identifier: MIT
"""Use three 16-bit PWM outputs as one common-cathode or common-anode LED."""


class RgbLed:
    def __init__(self, red_duty, green_duty, blue_duty, common_anode=False):
        """Each callback accepts one 0..65535 electrical duty value."""
        self._outputs = (red_duty, green_duty, blue_duty)
        self._common_anode = common_anode
        self._brightness = 255
        self.clear()

    def _update(self):
        for output, intensity in zip(self._outputs, self._color):
            duty = (intensity * self._brightness + 127) // 255
            output((255 - duty if self._common_anode else duty) * 257)

    @staticmethod
    def _check(level):
        if not isinstance(level, int) or not 0 <= level <= 255:
            raise ValueError("RGB levels must be integers from 0 to 255")

    def write(self, red, green, blue):
        color = (red, green, blue)
        for level in color:
            self._check(level)
        self._color = color
        self._update()

    def set_brightness(self, level):
        self._check(level)
        self._brightness = level
        self._update()

    def clear(self):
        self.write(0, 0, 0)
