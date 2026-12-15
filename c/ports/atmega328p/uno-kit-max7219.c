/* SPDX-License-Identifier: MIT */
#include <crisp/spi_peripherals.h>
#include <crisp/uno_kit_max7219.h>

#include "uno-kit-spi-transfer.h"

static const struct crisp_spi_bus matrix_bus = {0, uno_kit_spi_transfer};
static unsigned char rows[CRISP_MAX7219_CHAIN_MAX_DEVICES][8];
static int device_count;

static int valid_device(int device)
{
    return device >= 0 && device < device_count;
}

static int valid_index(int index)
{
    return index >= 0 && index < 8;
}

static int valid_octet(int value)
{
    return value >= 0 && value <= 255;
}

/* The write callers validate all arguments before reaching the transport. */
static int write_command(int device, int reg, int value)
{
    if (!crisp_max7219_chain_write(&matrix_bus, device_count, device, reg, value)) return 0;
    device_count = 0;
    return -2;
}

int clmax7219begin(int devices, int intensity)
{
    int device, y;
    if (devices < 1 || devices > CRISP_MAX7219_CHAIN_MAX_DEVICES || intensity < 0 || intensity > 15)
        return -1;
    device_count = 0;
    uno_kit_spi_setup(0);
    if (crisp_max7219_chain_init(&matrix_bus, devices, intensity)) return -2;
    for (device = 0; device < devices; ++device)
        for (y = 0; y < 8; ++y) rows[device][y] = 0;
    device_count = devices;
    return 0;
}

int clmax7219devices(void) { return device_count; }

int clmax7219brightness(int device, int intensity)
{
    if (!valid_device(device) || intensity < 0 || intensity > 15) return -1;
    return write_command(device, 10, intensity);
}

int clmax7219sleep(int device, int enabled)
{
    if (!valid_device(device) || (enabled != 0 && enabled != 1)) return -1;
    return write_command(device, 12, 1 - enabled);
}

int clmax7219row(int device, int index, int pattern)
{
    int status;
    if (!valid_device(device) || !valid_index(index) || !valid_octet(pattern)) return -1;
    status = write_command(device, index + 1, pattern);
    if (!status) rows[device][index] = (unsigned char)pattern;
    return status;
}

int clmax7219pixel(int device, int y, int x, int on)
{
    int mask, previous;
    if (!valid_device(device) || !valid_index(y) || !valid_index(x) || (on != 0 && on != 1))
        return -1;
    mask = 128 >> x;
    previous = rows[device][y];
    return clmax7219row(device, y, on ? previous | mask : previous & ~mask);
}

int clmax7219column(int device, int index, int pattern)
{
    int y, status;
    if (!valid_device(device) || !valid_index(index) || !valid_octet(pattern)) return -1;
    for (y = 0; y < 8; ++y) {
        status = clmax7219pixel(device, y, index, (pattern & (128 >> y)) != 0);
        if (status) return status;
    }
    return 0;
}

int clmax7219clear(int device)
{
    int y, status;
    if (!valid_device(device)) return -1;
    for (y = 0; y < 8; ++y) {
        status = clmax7219row(device, y, 0);
        if (status) return status;
    }
    return 0;
}
