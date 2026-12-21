/* SPDX-License-Identifier: MIT */
/* Shared state and dispatch for the extended I2C device API. */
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
