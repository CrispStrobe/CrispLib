/* SPDX-License-Identifier: MIT */
#include <crisp/circuit_devices.h>

extern int crisp_bmp280_decode(const unsigned char *, const unsigned char *, struct crisp_bmp280_sample *);

static struct crisp_bmp280_sample bmp_sample;
static unsigned char bmp_valid;
static unsigned char trim_bytes[24];

/* Register read or write using the shared STC89 transport buffer. */
static int bmp_transfer(unsigned char address, unsigned char reg, unsigned char value, unsigned char read_count)
{
    crisp_stc89_i2c_frame[0] = (unsigned char)(address * 2);
    crisp_stc89_i2c_frame[1] = read_count ? 1 : 2;
    crisp_stc89_i2c_frame[2] = read_count;
    crisp_stc89_i2c_frame[3] = reg;
    crisp_stc89_i2c_frame[4] = value;
    crisp_stc89_i2c_transfer();
    return crisp_stc89_i2c_frame[CRISP_STC89_I2C_STATUS] ?
        (int)crisp_stc89_i2c_frame[CRISP_STC89_I2C_STATUS] - 256 : 0;
}

#define bmp_data (crisp_stc89_i2c_frame + CRISP_STC89_I2C_READ_OFFSET)

static int bmp_begin(unsigned char address)
{
    int status = bmp_transfer(address, 0xd0, 0, 1);
    if (status || bmp_data[0] != 0x58)
        return status ? status : -1;
    status = bmp_transfer(address, 0xf4, 0x27, 0);
    return status ? status : wait_ms(10);
}

static int bmp_read(unsigned char address)
{
    int status;
    unsigned char offset, i;
    for (offset = 0; offset < sizeof trim_bytes; offset += 8) {
        status = bmp_transfer(address, 0x88 + offset, 0, 8);
        if (status)
            return status;
        for (i = 0; i < 8; ++i)
            trim_bytes[offset + i] = bmp_data[i];
    }
    status = bmp_transfer(address, 0xf7, 0, 6);
    if (!status)
        status = crisp_bmp280_decode(trim_bytes, bmp_data, &bmp_sample);
    bmp_valid = status == 0;
    return status;
}

#define bmp_address(scl, sda, address) \
    ((scl) == SCL && (sda) == SDA && ((address) == 0x76 || (address) == 0x77))

#ifdef __SDCC_mcs51
#define CRISP_MEASURE_BMP280
#include <crisp/circuit_measurements.h>
int clcircuit(int service, int a, int b, int c, int d)
{
    if (service == CL_CIRCUIT_BMP_VALUE)
        return a || b || c || d ? CRISP_MEASUREMENT_UNAVAILABLE :
            crisp_bmp280_temperature(bmp_sample.centidegrees, bmp_valid);
    if (service == CL_CIRCUIT_BMP_FIELD) {
        if (!bmp_valid || (a != 0 && a != 1) || b || c || d)
            return -1;
        return a ? (int)bmp_sample.decapascals : bmp_sample.centidegrees + 4000;
    }
    if (service != CL_CIRCUIT_BMP_START && service != CL_CIRCUIT_BMP_READ)
        return -1;
    bmp_valid = 0;
    if (!bmp_address(a, b, c) || d)
        return -1;
    return service == CL_CIRCUIT_BMP_START ? bmp_begin((unsigned char)c) : bmp_read((unsigned char)c);
}
#else
/* The ACK MCS-51 bindings call the device directly to keep the EM
 * stack frames within on-chip RAM. */
#ifndef CRISP_STC89_ACK_BMP_BASIC
int clbmp280begin(int scl, int sda, int address)
{
    bmp_valid = 0;
    return bmp_address(scl, sda, address) ? bmp_begin((unsigned char)address) : -1;
}

int clbmp280sample(int scl, int sda, int address)
{
    bmp_valid = 0;
    return bmp_address(scl, sda, address) ? bmp_read((unsigned char)address) : -1;
}

int clbmp280temperaturecode(void)
{
    return bmp_valid ? bmp_sample.centidegrees + 4000 : -1;
}

int clbmp280pressure(void)
{
    return bmp_valid ? (int)bmp_sample.decapascals : -1;
}

#else
void clbbmp280begin(int *result, const int *address, const int *sda, const int *scl)
{
    bmp_valid = 0;
    *result = bmp_address(*scl, *sda, *address) ? bmp_begin((unsigned char)*address) : -1;
}

void clbbmp280sample(int *result, const int *address, const int *sda, const int *scl)
{
    bmp_valid = 0;
    *result = bmp_address(*scl, *sda, *address) ? bmp_read((unsigned char)*address) : -1;
}

void clbbmp280temperaturecode(int *result)
{
    *result = bmp_valid ? bmp_sample.centidegrees + 4000 : -1;
}

void clbbmp280pressure(int *result)
{
    *result = bmp_valid ? (int)bmp_sample.decapascals : -1;
}
#endif
#endif
