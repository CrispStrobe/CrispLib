/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <stddef.h>
#include <crisp/circuit.h>
#include <crisp/circuit_api.h>
#define CRISP_MEASURE_DAC
#define CRISP_MEASURE_ADC
#define CRISP_MEASURE_LIGHT
#define CRISP_MEASURE_TMP36
#define CRISP_MEASURE_BMP280
#define CRISP_MEASURE_ANGLE
#include <crisp/circuit_measurements.h>
#define CRISP_DIGITAL_BITS
#define CRISP_DIGITAL_BUTTON
#define CRISP_DIGITAL_KEYS
#include <crisp/circuit_digital.h>

static int seen[5], count, fail_at;

int clcircuit(int service, int a, int b, int c, int d)
{
    seen[0] = service;
    seen[1] = a;
    seen[2] = b;
    seen[3] = c;
    seen[4] = d;
    return ++count == fail_at ? -3 : 0;
}

/* Keep the bus oracle independent of the angle conversion. */
static int angle_reply;
int crisp_as5600_read(const struct crisp_i2c_bus *bus, int selector)
{
    assert(bus == NULL);
    assert(selector == 0 || selector == 2);
    return angle_reply;
}

static void check_digital_controls(void)
{
    int pending, stable;

    assert(clbuttonpoll(2, 0, 3, 0) == 0);
    assert(seen[0] == CL_CIRCUIT_BUTTON_POLL && seen[1] == 2 &&
        seen[2] == 0 && seen[3] == 3 && seen[4] == 0);
    assert(clkeypad4debounce(0, -2, 3) == 0);
    assert(seen[0] == CL_CIRCUIT_DIGITAL_VALUE && seen[1] == CRISP_DIGITAL_KEYPAD_DEBOUNCE &&
        seen[2] == 0 && seen[3] == 0 && seen[4] == 3);

    assert(crisp_circuit_digital(CRISP_DIGITAL_BIT, 165, 0, 0) == 1);
    assert(crisp_circuit_digital(CRISP_DIGITAL_BIT, 165, 1, 0) == 0);
    assert(crisp_circuit_digital(CRISP_DIGITAL_BIT, 165, 7, 0) == 1);
    assert(crisp_circuit_digital(CRISP_DIGITAL_BIT, 165, 8, 0) == -1);
    assert(crisp_circuit_digital(CRISP_DIGITAL_SET_BIT, 165, 1, 1) == 167);
    assert(crisp_circuit_digital(CRISP_DIGITAL_MASK, 255, 12, 8) == 251);
    assert(crisp_circuit_digital(CRISP_DIGITAL_BUTTON_LEVEL, 509, 0, 0) == 1);
    assert(crisp_circuit_digital(CRISP_DIGITAL_BUTTON_EVENT, 0, 2, 0) == 0);
    assert(crisp_circuit_digital(CRISP_DIGITAL_BUTTON_EVENT, 0, 1, 0) == 1);
    assert(crisp_circuit_digital(CRISP_DIGITAL_BUTTON_EVENT, 1, 0, 0) == 2);

    pending = crisp_keypad_debounce(0, 12, 2);
    assert(crisp_circuit_digital(CRISP_DIGITAL_KEYPAD_STABLE, pending, 0, 0) == 0);
    assert(crisp_keypad_debounce(pending, 0, 2) == 0);
    assert(crisp_keypad_debounce(pending, 1, 2) == -1);
    stable = crisp_keypad_debounce(pending, 12, 2);
    assert(stable == 10);
    assert(crisp_circuit_digital(CRISP_DIGITAL_KEYPAD_PRESSED, 0, stable, 0) == 10);
    assert(crisp_circuit_digital(CRISP_DIGITAL_KEYPAD_ASCII, stable, 0, 0) == 56);
    assert(crisp_keypad_debounce(stable, 0, 2) == stable);
    pending = crisp_keypad_debounce(stable, 18, 2);
    assert(crisp_keypad_debounce(pending, 18, 2) == 16);
    assert(crisp_circuit_digital(CRISP_DIGITAL_KEYPAD_PRESSED, stable, 16, 0) == 16);
    assert(crisp_circuit_digital(CRISP_DIGITAL_KEYPAD_RELEASED, stable, 16, 0) == 10);
    assert(crisp_keypad_debounce(4623, 18, 16) == 16);
    assert(crisp_circuit_digital(CRISP_DIGITAL_KEYPAD_STABLE, 4624, 0, 0) == -1);
}

int main(void)
{
    assert(cleepromwritebyte(19, 18, 80, 7, 91) == 0);
    assert(seen[0] == CL_CIRCUIT_EEPROM_WRITE && seen[1] == 2450 &&
        seen[2] == 80 && seen[3] == 7 && seen[4] == 91);
    assert(cleepromwritebyte(19, 128, 80, 7, 91) == -1);
    assert(cleepromreadbyte(-1, 18, 80, 7) == -1);
    assert(cloledpagewrite(19, 18, 60, 7, 128, 1) == -1);
    assert(count == 1);

    assert(clmatrixrow(7, 165) == 0);
    assert(seen[0] == CL_CIRCUIT_MATRIX_WRITE && seen[1] == 8 && seen[2] == 165);
    assert(clmpu6050gyrozbyte(1) == 0);
    assert(seen[0] == CL_CIRCUIT_SENSOR_BYTE && seen[1] == 6 && seen[2] == 1);
    assert(clmotorbrake(9349) == 0);
    assert(seen[0] == CL_CIRCUIT_L293D_COMMAND && seen[1] == 9349 && seen[2] == 3);

    assert(cldacwritemillivolts(19, 18, 97, 1650, 3300) == 0);
    assert(seen[0] == CL_CIRCUIT_DAC_MV && seen[1] == 2450 &&
        seen[2] == 97 && seen[3] == 1650 && seen[4] == 3300);
    assert(cladcreadmillivolts(7, 5500) == 0);
    assert(seen[0] == CL_CIRCUIT_ADC_MV && seen[1] == 7 && seen[2] == 5500);
    assert(cllightluxremainder() == 0);
    assert(seen[0] == CL_CIRCUIT_LIGHT_LUX_PART && seen[1] == 1);
    assert(clina219powermilliwatts(100) == 0);
    assert(seen[0] == CL_CIRCUIT_INA219_VALUE && seen[1] == 3 && seen[2] == 100);
    assert(cltmp36frommillivolts(-1) == CRISP_MEASUREMENT_UNAVAILABLE);

    assert(crisp_dac_code_mv(-1, 3300) == -1);
    assert(crisp_dac_code_mv(0, 0) == -1);
    assert(crisp_dac_code_mv(1, 819) == 5);
    assert(crisp_dac_code_mv(1650, 3300) == 2048);
    assert(crisp_dac_code_mv(3300, 3300) == 4095);
    assert(crisp_dac_code_mv(5497, 5500) == 4094);
    assert(crisp_dac_code_mv(5498, 5500) == 4095);
    assert(crisp_dac_code_mv(3301, 3300) == -1);
    assert(crisp_adc_scale_mv(512, 3300) == 1650);
    assert(crisp_adc_scale_mv(1023, 5500) == 5495);
    assert(crisp_adc_scale_mv(1024, 5000) == -1);
    assert(crisp_adc_scale_mv(-3, 5000) == -3);
    assert(crisp_tmp36_deci_c(400) == -100);
    assert(crisp_tmp36_deci_c(499) == -1);
    assert(crisp_tmp36_deci_c(500) == 0);
    assert(crisp_tmp36_deci_c(750) == 250);
    assert(crisp_tmp36_deci_c(-1) == CRISP_MEASUREMENT_UNAVAILABLE);

    assert(crisp_circuit_lux_part(32767U, 1, 0, 0, 0, 0) == 32);
    assert(crisp_circuit_lux_part(32767U, 1, 1, 0, 0, 0) == 767);
    assert(crisp_circuit_lux_part(32768U, 1, 1, 0, 0, 0) == 768);
    assert(crisp_circuit_lux_part(65535U, 1, 0, 0, 0, 0) == 65);
    assert(crisp_circuit_lux_part(65535U, 1, 1, 0, 0, 0) == 535);
    assert(crisp_circuit_lux_part(65535U, 0, 1, 0, 0, 0) == -1);

    angle_reply = 3072;
    assert(crisp_angle_value(NULL, 0, 0) == 2700);
    assert(crisp_angle_value(NULL, 0, 1024) == 1800);
    assert(crisp_angle_value(NULL, 0, 3072) == 0);
    angle_reply = 0;
    assert(crisp_angle_value(NULL, 0, 1) == 3599);
    angle_reply = 32;
    assert(crisp_angle_value(NULL, 1, 0) == 1);
    angle_reply = -3;
    assert(crisp_angle_value(NULL, 0, 0) == -3);
    assert(crisp_angle_value(NULL, 1, 0) == -3);
    assert(clangledegreestenths(19, 18, 4096) == -1);
    assert(clangledegreestenths(19, 18, 1024) == 0);
    assert(seen[0] == CL_CIRCUIT_ANGLE_VALUE && seen[1] == 19 && seen[4] == 1024);
    assert(crisp_bmp280_temperature(2750, 1) == 275);
    assert(crisp_bmp280_temperature(-1250, 1) == -125);
    assert(crisp_bmp280_temperature(-275, 1) == -28);
    assert(crisp_bmp280_temperature(0, 0) == CRISP_MEASUREMENT_UNAVAILABLE);
    assert(clmpu6050gyrotenthsdps(1) == 0);
    assert(seen[0] == CL_CIRCUIT_SENSOR_VALUE && seen[1] == 3 && seen[2] == 5 && seen[3] == 0);
    assert(clmpu6050accelerationmg(3) == CRISP_MEASUREMENT_UNAVAILABLE);

    fail_at = count + 2;
    assert(cllcd16text("abc", 3) == -3);
    assert(count == fail_at && seen[0] == CL_CIRCUIT_LCD_PUT && seen[1] == 'b');
    assert(cllcd16text(NULL, 1) == -1);
    assert(cllcd16text(NULL, 0) == 0);
    assert(cloledtext(126, 61, 1, "XY", 2) == 0);
    assert(count == fail_at + 1 && seen[0] == CL_CIRCUIT_OLED_GLYPH &&
        seen[1] == 126 && seen[2] == 61 && seen[4] == 'X');
    assert(clsegment595show(11, 13, 10, 16, 1) == 0);
    assert(seen[0] == CL_CIRCUIT_SEGMENT595_POINT && seen[4] == 33);
    assert(clsegment595show(11, 13, 10, 17, 0) == -1);
    assert(clmatrixclear() == 0 && seen[0] == CL_CIRCUIT_MATRIX_FILL && seen[1] == 0);
    assert(clmatrixrowwithpixel(165, 1, 1) == 0);
    assert(seen[0] == CL_CIRCUIT_DIGITAL_VALUE && seen[1] == CRISP_DIGITAL_SET_BIT);
    assert(cllcdbacklight(1) == 0 && seen[0] == CL_CIRCUIT_LCD_BACKLIGHT && seen[1] == 1);
    assert(cloledpixel(127, 63, 1) == 0);
    assert(seen[0] == CL_CIRCUIT_OLED_PIXEL && seen[1] == 127 && seen[2] == 63 && seen[3] == 1);
    assert(cloledpixel(128, 63, 1) == -1);
    assert(clrtcsetdatetime(2024, 2, 29, 23, 58, 59) == 0);
    assert(seen[0] == CL_CIRCUIT_RTC_DATETIME && seen[1] == 24 &&
        seen[2] == 93 && seen[3] == 23 && seen[4] == 3771);
    fail_at = count;
    assert(clrtcsetdatetime(2100, 2, 29, 23, 58, 59) == -1 && count == fail_at);
    assert(clrtcsetdatetime(2024, 2, 29, 23, 58, 60) == -1 && count == fail_at);
    check_digital_controls();
    return 0;
}
