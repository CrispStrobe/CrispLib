/* SPDX-License-Identifier: MIT */
#include "i2c-pins.h"
#include <crisp/i2c_device_circuit.h>

static struct crisp_i2c_bus bus;
static struct crisp_i2c_byte_bus bytes;
static struct i2c_device_state devices;

int crisp_stm32f030_circuit_init(void)
{
    int device;
    STM32_GPIO_CLOCK |= STM32_GPIO_CLOCK_MASK;
    STM32_TIMER_CLOCK |= STM32_TIMER_CLOCK_MASK;
    GPIO_SET_RESET = PIN(SCL + 16) | PIN(SDA + 16);
    output(SCL, 0);
    output(SDA, 0);
    devices.rtc_selected = devices.rtc_ready = 0;
    for (device = 0; device < I2C_DEVICE_COUNT; ++device)
        devices.ready[device] = 0;
    return bind_i2c(&bus, &bytes);
}

int clcircuit(int service, int a, int b, int c, int d)
{
    if (!bus.exchange || a < 0 || b < 0 || c < 0 || d < 0)
        return CRISP_I2C_GPIO_INVALID;

    switch (service) {
    case CL_CIRCUIT_WAIT:
        return b || c || d ? CRISP_I2C_GPIO_INVALID : bus.delay_ms(bus.context, a);
    case CL_CIRCUIT_DS1307_SELECT:
        if (a != SCL || b != SDA) {
            devices.rtc_selected = 0;
            return CRISP_I2C_GPIO_INVALID;
        }
        break;
    case CL_CIRCUIT_DS1307_SAMPLE:
        if (a != SCL || b != SDA) {
            devices.rtc_ready = 0;
            return CRISP_I2C_GPIO_INVALID;
        }
        break;
    case CL_CIRCUIT_MCP23017_CONFIGURE:
    case CL_CIRCUIT_MCP23017_WRITE:
    case CL_CIRCUIT_MCP23017_READ:
        if (a != SCL * 128 + SDA)
            return CRISP_I2C_GPIO_INVALID;
        break;
    case CL_CIRCUIT_I2C_MEASURE_CONTROL:
    case CL_CIRCUIT_I2C_MEASURE_SAMPLE:
        if (a != SCL * 128 + SDA) {
            if (c < I2C_DEVICE_COUNT) devices.ready[c] = 0;
            return CRISP_I2C_GPIO_INVALID;
        }
        break;
    }
    return i2c_device_service(&devices, &bus, service, a, b, c, d);
}
