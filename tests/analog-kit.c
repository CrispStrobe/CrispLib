/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include "crisp/analog_kit.h"

int main(void)
{
    int raw, last = -200;
    for (raw = 0; raw <= 1023; ++raw) {
        int scale = (int)((raw * 1000L + 511) / 1023);
        assert(crisp_analog_scale(raw, 0, 1023) == scale);
        assert(crisp_analog_scale(1023 - raw, 1023, 0) == scale);
    }
    assert(crisp_analog_scale(511, 100, 510) == 1000);
    assert(crisp_analog_scale(0, 100, 510) == 0);
    assert(crisp_analog_scale(512, 512, 512) == CRISP_ANALOG_INVALID);
    assert(crisp_analog_scale(1024, 0, 1023) == CRISP_ANALOG_INVALID);
    assert(crisp_joystick_axis(512, 0, 512, 1023, 20) == 0);
    assert(crisp_joystick_axis(492, 0, 512, 1023, 20) == 0);
    assert(crisp_joystick_axis(532, 0, 512, 1023, 20) == 0);
    assert(crisp_joystick_axis(768, 0, 512, 1023, 20) == 481);
    assert(crisp_joystick_axis(246, 0, 512, 1023, 20) == -500);
    assert(crisp_joystick_axis(0, 20, 512, 1000, 20) == -1000);
    assert(crisp_joystick_axis(1023, 20, 512, 1000, 20) == 1000);
    assert(crisp_joystick_axis(512, 0, 512, 1023, 511) == CRISP_ANALOG_INVALID);
    assert(crisp_ntc3950_temperature(512, 1) == 250);
    assert(crisp_ntc3950_temperature(512, 0) == 250);
    assert(crisp_ntc3950_temperature(89, 1) == -200);
    assert(crisp_ntc3950_temperature(957, 1) == 1000);
    assert(crisp_ntc3950_temperature(88, 1) == CRISP_ANALOG_INVALID);
    assert(crisp_ntc3950_temperature(958, 1) == CRISP_ANALOG_INVALID);
    assert(crisp_ntc3950_temperature(0, 0) == CRISP_ANALOG_INVALID);
    assert(crisp_ntc3950_temperature(1023, 1) == CRISP_ANALOG_INVALID);
    for (raw = 89; raw <= 957; ++raw) {
        int result = crisp_ntc3950_temperature(raw, 1);
        assert(result >= last && result <= 1000);
        assert(result == crisp_ntc3950_temperature(1024 - raw, 0));
        last = result;
    }
    return 0;
}
