/* SPDX-License-Identifier: MIT */
#ifndef CRISP_QMI8658C_H
#define CRISP_QMI8658C_H

#include "crisp/i2c_peripherals.h"

#define CRISP_QMI8658C_ADDRESS_HIGH 0x6a
#define CRISP_QMI8658C_ADDRESS_LOW 0x6b

/* Combined accelerometer and gyro ODR codes; nominal rates in Hz. */
enum crisp_qmi8658c_rate {
    CRISP_QMI8658C_7174_HZ, CRISP_QMI8658C_3587_HZ, CRISP_QMI8658C_1794_HZ,
    CRISP_QMI8658C_897_HZ, CRISP_QMI8658C_448_HZ, CRISP_QMI8658C_224_HZ,
    CRISP_QMI8658C_112_HZ, CRISP_QMI8658C_56_HZ, CRISP_QMI8658C_28_HZ
};

enum crisp_qmi8658c_filter {
    CRISP_QMI8658C_FILTER_OFF, CRISP_QMI8658C_FILTER_2_66_PERCENT,
    CRISP_QMI8658C_FILTER_3_63_PERCENT, CRISP_QMI8658C_FILTER_5_39_PERCENT,
    CRISP_QMI8658C_FILTER_13_37_PERCENT
};

struct crisp_qmi8658c_config {
    int accel_g;     /* 2, 4, 8 or 16 */
    int gyro_dps;    /* 16, 32, 64, 128, 256, 512 or 1024 */
    enum crisp_qmi8658c_rate rate;
    enum crisp_qmi8658c_filter accel_filter, gyro_filter;
};

/* Start zero-initialized. Reinitialize after a failed configuration. */
struct crisp_qmi8658c {
    const struct crisp_i2c_bus *bus;
    unsigned char address;
    unsigned char active;
    unsigned int accel_g, gyro_dps;
};

struct crisp_qmi8658c_raw {
    int accel[3], gyro[3], temperature;
};

struct crisp_qmi8658c_sample {
    float accel_g[3], gyro_dps[3], temperature_c;
};

/* Pass null config for +/-2 g, +/-256 degrees/s, 112.1 Hz and 5.39% LPF.
 * Bus must supply exchange and delay_ms. Returns 0 on success; negative
 * values indicate invalid arguments, wrong chip, timeout or transport error.
 * This initializes SyncSample with hardware data locking and resets old settings. */
int crisp_qmi8658c_begin(struct crisp_qmi8658c *, const struct crisp_i2c_bus *, int address,
                        const struct crisp_qmi8658c_config *);
/* Returns 1 with a coherent new sample, 0 when none is available, or a
 * negative error. Output is assigned only when a sample was captured. */
int crisp_qmi8658c_read_raw(struct crisp_qmi8658c *, struct crisp_qmi8658c_raw *);
int crisp_qmi8658c_read(struct crisp_qmi8658c *, struct crisp_qmi8658c_sample *);
/* Turn off both sensors and restore clock gating. Call begin to restart. */
int crisp_qmi8658c_end(struct crisp_qmi8658c *);

#endif
