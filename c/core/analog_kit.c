/* SPDX-License-Identifier: MIT */
#include "crisp/analog_kit.h"

static int valid_code(int value) { return value >= 0 && value <= 1023; }

/* Decimal long division keeps the products within a 16-bit integer. */
static int scale_1000(int numerator, int denominator)
{
    int digit, result = 0;
    if (numerator <= 0) return 0;
    if (numerator >= denominator) return 1000;
    for (digit = 0; digit < 3; ++digit) {
        numerator *= 10;
        result = result * 10 + numerator / denominator;
        numerator %= denominator;
    }
    return result + (numerator * 2 >= denominator);
}

int crisp_analog_scale(int raw, int zero, int full)
{
    if (!valid_code(raw) || !valid_code(zero) || !valid_code(full) || zero == full)
        return CRISP_ANALOG_INVALID;
    if (zero < full) return scale_1000(raw - zero, full - zero);
    return scale_1000(zero - raw, zero - full);
}

int crisp_joystick_axis(int raw, int low, int center, int high, int dead_zone)
{
    int left, right;
    if (!valid_code(raw) || !valid_code(low) || !valid_code(high) || center <= low || center >= high ||
            dead_zone < 0 || dead_zone >= center - low || dead_zone >= high - center)
        return CRISP_ANALOG_INVALID;
    left = center - dead_zone;
    right = center + dead_zone;
    if (raw < left) return -scale_1000(left - raw, left - low);
    if (raw > right) return scale_1000(raw - right, high - right);
    return 0;
}

int crisp_ntc3950_temperature(int raw, int high_side)
{
    /* Codes at 5 C intervals. R/R25 = exp(3950 * (1/T - 1/298.15)).
     * With the NTC on the high side, code = round(1024 / (1 + R/R25)). */
    static const unsigned short code[] = {
        89, 116, 150, 190, 235, 285, 339, 396, 454, 512, 568, 620, 669,
        714, 754, 789, 820, 847, 871, 891, 909, 924, 937, 948, 957
    };
    int i, span, offset;
    const int last = sizeof code / sizeof code[0] - 1;
    if (raw < 1 || raw > 1022 || (high_side != 0 && high_side != 1)) return CRISP_ANALOG_INVALID;
    if (!high_side) raw = 1024 - raw;
    if (raw < (int)code[0] || raw > (int)code[last]) return CRISP_ANALOG_INVALID;
    for (i = 1; i < last && raw > (int)code[i]; ++i) {}
    span = code[i] - code[i - 1];
    offset = raw - (int)code[i - 1];
    return -200 + (i - 1) * 50 + (offset * 50 + span / 2) / span;
}

int crisp_analog_curve_set(struct crisp_analog_curve *curve,
                           int adc0, int value0, int adc1, int value1,
                           int adc2, int value2)
{
    if (!curve || !valid_code(adc0) || !valid_code(adc1) || !valid_code(adc2) ||
        !((adc0 < adc1 && adc1 < adc2) || (adc0 > adc1 && adc1 > adc2)) ||
        value0 < 0 || value2 > 32767 || value0 >= value1 || value1 >= value2)
        return CRISP_ANALOG_INVALID;
    curve->adc[0] = adc0;
    curve->adc[1] = adc1;
    curve->adc[2] = adc2;
    curve->value[0] = value0;
    curve->value[1] = value1;
    curve->value[2] = value2;
    return 0;
}

static int interpolate(unsigned int offset, unsigned int width, unsigned int rise)
{
    unsigned int bit, remainder = 0, quotient = 0;
    /* Divide offset * rise without building the wide product. The quotient
     * never exceeds rise, and the remainder before dividing is < 3 * width. */
    for (bit = 16384u; bit; bit >>= 1) {
        remainder = 2u * remainder + ((rise & bit) ? offset : 0u);
        quotient = 2u * quotient + remainder / width;
        remainder %= width;
    }
    return (int)(quotient + (2u * remainder >= width));
}

int crisp_analog_curve_read(const struct crisp_analog_curve *curve, int raw)
{
    int first, middle, last, segment, base, span;
    if (!curve || !valid_code(raw) || curve->adc[0] == curve->adc[2])
        return CRISP_ANALOG_INVALID;
    first = curve->adc[0];
    middle = curve->adc[1];
    last = curve->adc[2];
    if (first > last) {
        first = 1023 - first;
        middle = 1023 - middle;
        last = 1023 - last;
        raw = 1023 - raw;
    }
    if (raw <= first) return curve->value[0];
    if (raw >= last) return curve->value[2];
    segment = raw > middle;
    base = segment ? middle : first;
    span = (segment ? last : middle) - base;
    return curve->value[segment] +
        interpolate(raw - base, span, curve->value[segment + 1] - curve->value[segment]);
}
