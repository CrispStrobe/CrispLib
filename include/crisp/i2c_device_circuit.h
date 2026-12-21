/* SPDX-License-Identifier: MIT */
/* Shared state and dispatch for the extended I2C device API. */
#include <crisp/circuit.h>
#include <crisp/circuit_measurements.h>
#include <crisp/i2c_peripherals.h>
#include <crisp/i2c_sensors.h>

enum { DS1621, ADXL345, SHT3X, I2C_DEVICE_COUNT };
struct i2c_device_state {
    int rtc_selected, rtc_scl, rtc_sda, rtc_ready;
    struct crisp_ds1307_clock rtc;
    int ready[I2C_DEVICE_COUNT];
    int half_degrees, axes[3];
    struct crisp_sht3x_sample sht3x;
};

static int i2c_device_value(const struct i2c_device_state *state, int device, int field)
{
    switch (device) {
    case DS1621:
        return state->ready[device] && field == 0 ? state->half_degrees : CRISP_MEASUREMENT_UNAVAILABLE;
    case ADXL345:
        return state->ready[device] && field >= 0 && field < 3 ?
            state->axes[field] : CRISP_MEASUREMENT_UNAVAILABLE;
    case SHT3X:
        if (field == 0)
            return state->ready[device] ? state->sht3x.centidegrees : CRISP_MEASUREMENT_UNAVAILABLE;
        if (field == 1 && state->ready[device])
            return state->sht3x.hundredths_rh;
    }
    return -1;
}

static int i2c_device_measure(struct i2c_device_state *state, const struct crisp_i2c_bus *bus,
    int service, int address, int device, int start)
{
    int status;
    if (device < 0 || device >= I2C_DEVICE_COUNT)
        return -1;
    state->ready[device] = 0;
    if (service == CL_CIRCUIT_I2C_MEASURE_CONTROL) {
        if (device == DS1621 && start >= 0 && start <= 1)
            return start ? crisp_ds1621_start(bus, address) : crisp_ds1621_stop(bus, address);
        if (device == ADXL345 && start == 1)
            return crisp_adxl345_start(bus, address);
        return -1;
    }
    if (start)
        return -1;
    switch (device) {
    case DS1621: status = crisp_ds1621_read(bus, address, &state->half_degrees); break;
    case ADXL345: status = crisp_adxl345_read(bus, address, state->axes); break;
    default: status = crisp_sht3x_read(bus, address, &state->sht3x); break;
    }
    state->ready[device] = status == 0;
    return status;
}

/* The caller resolves the logical pin numbers to the supplied bus before
 * dispatch. The DS1307 clock uses the selected pins only when setting it. */
static int i2c_device_service(struct i2c_device_state *state,
    const struct crisp_i2c_bus *bus, int service, int a, int b, int c, int d)
{
    int status;
    switch (service) {
    case CL_CIRCUIT_DS1307_SELECT:
        state->rtc_selected = 0;
        if (a > 127 || b > 127 || a == b || c || d) return -1;
        state->rtc_scl = a;
        state->rtc_sda = b;
        state->rtc_selected = 1;
        return 0;
    case CL_CIRCUIT_DS1307_SET:
        state->rtc_ready = 0;
        if (!state->rtc_selected || a > 99 || b > 415 || c > 23 || d > 3839)
            return -1;
        return crisp_ds1307_set_datetime(bus, 2000 + a, b / 32, b % 32, 0, c, d / 64, d % 64);
    case CL_CIRCUIT_DS1307_SAMPLE:
        state->rtc_ready = 0;
        if (c || d) return -1;
        status = crisp_ds1307_read(bus, &state->rtc);
        state->rtc_ready = status == 0;
        return status;
    case CL_CIRCUIT_DS1307_FIELD:
        if (!state->rtc_ready || a > CRISP_RTC_FIELDS || b || c || d) return -1;
        return a == CRISP_RTC_FIELDS ? state->rtc.halted : state->rtc.fields[a];
    case CL_CIRCUIT_MCP23017_CONFIGURE:
    case CL_CIRCUIT_MCP23017_WRITE:
    case CL_CIRCUIT_MCP23017_READ:
        if (a > 16383) return -1;
        if (service == CL_CIRCUIT_MCP23017_CONFIGURE)
            return crisp_mcp23017_configure_port(bus, b, c / 256, c % 256, d);
        if (service == CL_CIRCUIT_MCP23017_WRITE)
            return crisp_mcp23017_write_port(bus, b, c, d);
        return d ? -1 : crisp_mcp23017_read_port(bus, b, c);
    case CL_CIRCUIT_I2C_MEASURE_CONTROL:
    case CL_CIRCUIT_I2C_MEASURE_SAMPLE:
        if (a > 16383) return -1;
        return i2c_device_measure(state, bus, service, b, c, d);
    case CL_CIRCUIT_I2C_MEASURE_VALUE:
        return c || d ? -1 : i2c_device_value(state, a, b);
    default:
        return -1;
    }
}
