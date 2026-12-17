/* SPDX-License-Identifier: MIT */
#ifndef CRISP_CIRCUIT_MEASUREMENTS_H
#define CRISP_CIRCUIT_MEASUREMENTS_H

#include <crisp/circuit.h>

/* Valid physical readings fit in a signed word. Reserve its lowest value
 * for errors on APIs whose valid results may themselves be negative. */
#define CRISP_MEASUREMENT_UNAVAILABLE (-32767 - 1)

#ifdef CRISP_MEASURE_DAC
static int crisp_dac_code_mv(int target_mv, int reference_mv)
{
    int code, remainder, bit;

    if (reference_mv < 1 || reference_mv > 5500 ||
        target_mv < 0 || target_mv > reference_mv)
        return -1;
    if (target_mv == reference_mv)
        return 4095;

    /* Generate twelve fractional bits of target / reference. The
     * remainder stays below twice the reference, so a 16-bit target
     * can link this code without a wide integer division routine. */
    code = 0;
    remainder = target_mv;
    for (bit = 0; bit < 12; ++bit) {
        remainder *= 2;
        code *= 2;
        if (remainder >= reference_mv) {
            remainder -= reference_mv;
            ++code;
        }
    }
    if (code < 4095 && remainder * 2 >= reference_mv)
        ++code;
    return code;
}
#endif

#ifdef CRISP_MEASURE_ADC
static int crisp_adc_scale_mv(int code, int reference_mv)
{
    if (code < 0) return code;
    if (code > 1023 || reference_mv < 1 || reference_mv > 5500) return -1;
    return (int)((code * (long)reference_mv + 512L) >> 10);
}
#endif

#ifdef CRISP_MEASURE_LIGHT
static int crisp_circuit_lux_part(unsigned lux, int ready, int part, int b, int c, int d)
{
    if (!ready || part < 0 || part > 1 || b || c || d) return -1;
    return (int)(part ? lux % 1000U : lux / 1000U);
}
#endif

#ifdef CRISP_MEASURE_TMP36
static int crisp_tmp36_deci_c(int millivolts)
{
    return millivolts < 0 || millivolts > 5500 ?
        CRISP_MEASUREMENT_UNAVAILABLE : millivolts - 500;
}
#endif

#ifdef CRISP_MEASURE_INA219
static int crisp_ina219_convert(unsigned shunt_word, unsigned bus_word, int field, int shunt_milliohms)
{
    int bus_mv;
    long shunt, current, value;

    bus_mv = (int)((bus_word >> 3) * 4U);
    if (field == 0)
        return shunt_milliohms == 0 ? bus_mv : -1;
    shunt = shunt_word;
    if (shunt >= 32768L) shunt -= 65536L;
    if (field == 1 && shunt_milliohms == 0)
        return (int)(shunt < 0 ? -((-shunt + 5L) / 10L) : (shunt + 5L) / 10L);
    if ((field != 2 && field != 3) || shunt_milliohms < 1 ||
        shunt_milliohms > 32767 || (bus_word & 1U))
        return CRISP_MEASUREMENT_UNAVAILABLE;
    current = (10L * (shunt < 0 ? -shunt : shunt) + shunt_milliohms / 2) / shunt_milliohms;
    if (current > 32767L) return CRISP_MEASUREMENT_UNAVAILABLE;
    value = field == 2 ? current : (current * bus_mv + 500L) / 1000L;
    if (value > 32767L) return CRISP_MEASUREMENT_UNAVAILABLE;
    return (int)(shunt < 0 ? -value : value);
}
#endif

#ifdef CRISP_MEASURE_ANGLE
#include <crisp/circuit_devices.h>

static int crisp_angle_value(const struct crisp_i2c_bus *bus, int selector, int zero)
{
    int raw;

    if (selector == 1) {
        if (zero) return -1;
        raw = crisp_as5600_read(bus, 2);
        return raw < 0 ? raw : (raw & 32) != 0;
    }
    if (selector != 0 || zero < 0 || zero > 4095) return -1;
    raw = crisp_as5600_read(bus, 0);
    if (raw < 0) return raw;
    raw = (raw - zero + 4096) & 4095;
    return (int)((3600L * raw + 2048L) >> 12);
}
#endif

#ifdef CRISP_MEASURE_BMP280
static int crisp_bmp280_temperature(int centidegrees, int ready)
{
    if (!ready) return CRISP_MEASUREMENT_UNAVAILABLE;
    return centidegrees < 0 ? -((-centidegrees + 5) / 10) : (centidegrees + 5) / 10;
}
#endif

#ifdef CRISP_MEASURE_SENSOR
#include <crisp/i2c_sensors.h>

/* Keep intermediate values within a 16-bit unsigned word. This also
 * lets compact firmware avoid wide division helpers on small stacks. */
static int crisp_sensor_convert(int kind, int field, int view, unsigned word)
{
    unsigned magnitude, result;
    int negative;

    if (kind == CRISP_SENSOR_TCS34725 && field >= 0 && field <= 3 && view >= 0 && view <= 1)
        return (int)(view ? word % 1000U : word / 1000U);
    /* 0.0672 lux per count is exactly 42/625. */
    if (kind == CRISP_SENSOR_VEML7700 && field == 0 && !view)
        return (int)(word / 625U * 42U + (word % 625U * 42U + 312U) / 625U);
    if (kind != CRISP_SENSOR_MPU6050) return -1;
    if (field < 0 || field > 6 || view) return CRISP_MEASUREMENT_UNAVAILABLE;
    negative = word >= 32768U;
    magnitude = negative ? 65535U - word + 1U : word;
    if (field < 3) {
        /* Scale by 125/2048 and round by splitting the product at bit 8. */
        result = (magnitude / 256U * 125U +
            (magnitude % 256U * 125U + 1024U) / 256U) / 8U;
    } else if (field == 3) {
        /* In tenths of a degree, the offset is 365.3 and the divider is 34. */
        int quotient = (int)(magnitude / 34U);
        unsigned remainder = magnitude % 34U;
        return negative ? 365 - quotient - (remainder >= 28U) :
            365 + quotient + (remainder >= 7U);
    } else {
        result = magnitude / 131U * 10U + (magnitude % 131U * 10U + 65U) / 131U;
    }
    return negative ? -(int)result : (int)result;
}
#endif

#endif
