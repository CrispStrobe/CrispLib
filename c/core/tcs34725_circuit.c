/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/i2c_sensors.h>
#include <crisp/tcs34725_circuit.h>

int crisp_tcs34725_circuit_begin(int packed_pins)
{
    return clcircuit(CL_CIRCUIT_SENSOR_INIT, packed_pins, 0x29, CRISP_SENSOR_TCS34725, 0);
}

long crisp_tcs34725_circuit_read_clear(int packed_pins)
{
    int low, high;
    int status = clcircuit(CL_CIRCUIT_SENSOR_READ, packed_pins, 0x29, CRISP_SENSOR_TCS34725, 0);
    if (status)
        return status;
    low = clcircuit(CL_CIRCUIT_SENSOR_BYTE, 0, 0, 0, 0);
    if (low < 0)
        return low;
    high = clcircuit(CL_CIRCUIT_SENSOR_BYTE, 0, 1, 0, 0);
    return high < 0 ? high : high * 256L + low;
}
