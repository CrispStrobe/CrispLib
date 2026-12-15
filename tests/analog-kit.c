/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include "crisp/analog_kit.h"

static void check_curves(void)
{
    struct crisp_analog_curve light = {{0}, {0}};
    struct crisp_analog_curve reversed = {{0}, {0}};
    int raw;
    assert(crisp_analog_curve_read(&light, 300) == CRISP_ANALOG_INVALID);
    assert(crisp_analog_curve_read(0, 300) == CRISP_ANALOG_INVALID);
    assert(crisp_analog_curve_set(0, 10, 0, 20, 1, 21, 32767) == CRISP_ANALOG_INVALID);
    assert(crisp_analog_curve_set(&light, 10, 0, 20, 1, 1019, 32767) == 0);
    assert(crisp_analog_curve_set(&reversed, 1013, 0, 1003, 1, 4, 32767) == 0);
    assert(crisp_analog_curve_set(&light, 10, 0, 10, 1, 1019, 32767) == CRISP_ANALOG_INVALID);
    assert(crisp_analog_curve_set(&light, 10, 0, 20, 32767, 1019, 32767) == CRISP_ANALOG_INVALID);
    assert(crisp_analog_curve_read(&light, -1) == CRISP_ANALOG_INVALID);
    assert(crisp_analog_curve_read(&light, 1024) == CRISP_ANALOG_INVALID);
    for (raw = 0; raw <= 1023; ++raw) {
        int expected;
        if (raw <= 10) expected = 0;
        else if (raw <= 20) expected = raw >= 15;
        else if (raw >= 1019) expected = 32767;
        else expected = 1 + (int)(((raw - 20) * 32766L + 499) / 999);
        assert(crisp_analog_curve_read(&light, raw) == expected);
        assert(crisp_analog_curve_read(&reversed, 1023 - raw) == expected);
    }
}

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
    check_curves();
    return 0;
}
