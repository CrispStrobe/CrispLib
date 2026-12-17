/* SPDX-License-Identifier: MIT */
#include <crisp/spi_peripherals.h>

static int max7219_valid(int reg, int value)
{
    return reg >= 1 && reg <= 15 && reg != 13 && reg != 14 &&
        value >= 0 && value <= 255 && (reg != 10 || value <= 15) &&
        (reg != 11 || value <= 7) && ((reg != 12 && reg != 15) || value <= 1);
}

int crisp_max7219_write(const struct crisp_spi_bus *bus, int reg, int value)
{
    unsigned char frame[2];
    if (!bus || !bus->transfer || !max7219_valid(reg, value))
        return -1;
    frame[0] = (unsigned char)reg;
    frame[1] = (unsigned char)value;
    return bus->transfer(bus->context, frame, 0, 2);
}

static const unsigned char matrix_registers[] = {12, 15, 9, 11, 10, 1, 2, 3, 4, 5, 6, 7, 8, 12};
static const unsigned char matrix_defaults[] = {0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1};

int crisp_max7219_fill(const struct crisp_spi_bus *bus, int row_mask)
{
    int row, status = 0;
    for (row = 1; row <= 8 && !status; ++row)
        status = crisp_max7219_write(bus, row, row_mask);
    return status;
}

int crisp_max7219_init(const struct crisp_spi_bus *bus, int intensity)
{
    int i, reg, status;
    if (intensity < 0 || intensity > 15)
        return -1;
    for (i = 0; i < (int)sizeof(matrix_registers); ++i) {
        reg = matrix_registers[i];
        status = crisp_max7219_write(bus, reg, reg == 10 ? intensity : matrix_defaults[i]);
        if (status)
            return status;
    }
    return 0;
}

int crisp_max7219_pair_write(const struct crisp_spi_bus *bus, int reg, int near_value, int far_value)
{
    unsigned char frame[4];
    if (!bus || !bus->transfer || !max7219_valid(reg, near_value) || !max7219_valid(reg, far_value))
        return -1;
    /* The first word shifts through the near panel to the far panel. */
    frame[0] = frame[2] = (unsigned char)reg;
    frame[1] = (unsigned char)far_value;
    frame[3] = (unsigned char)near_value;
    return bus->transfer(bus->context, frame, 0, 4);
}

int crisp_max7219_pair_init(const struct crisp_spi_bus *bus, int near_intensity, int far_intensity)
{
    int i, reg, status;
    if (!max7219_valid(10, near_intensity) || !max7219_valid(10, far_intensity))
        return -1;
    for (i = 0; i < (int)sizeof(matrix_registers); ++i) {
        reg = matrix_registers[i];
        status = crisp_max7219_pair_write(bus, reg,
            reg == 10 ? near_intensity : matrix_defaults[i],
            reg == 10 ? far_intensity : matrix_defaults[i]);
        if (status)
            return status;
    }
    return 0;
}

int crisp_mcp3008_read(const struct crisp_spi_bus *bus, int channel, int single_ended)
{
    unsigned char output[3], input[3];
    int status;
    if (!bus || !bus->transfer || channel < 0 || channel > 7 ||
        (single_ended != 0 && single_ended != 1))
        return -1;
    output[0] = 1;
    output[1] = (unsigned char)(single_ended * 128 + channel * 16);
    output[2] = 0;
    status = bus->transfer(bus->context, output, input, 3);
    return status ? status : (input[1] & 3) * 256 + input[2];
}
