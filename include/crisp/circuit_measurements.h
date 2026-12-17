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
    long code;

    if (reference_mv < 1 || reference_mv > 5500 ||
        target_mv < 0 || target_mv > reference_mv)
        return -1;

    code = (4096L * target_mv + reference_mv / 2) / reference_mv;
    return code > 4095 ? 4095 : (int)code;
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

#endif
