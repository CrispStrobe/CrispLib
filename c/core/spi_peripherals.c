/* SPDX-License-Identifier: MIT */
#include <crisp/spi_peripherals.h>

static int valid_command(const struct crisp_spi_bus *bus, int reg, int value)
{
    return bus && bus->transfer && value >= 0 && value <= 255 && reg >= 1 && reg <= 15 &&
        (reg != 10 || value <= 15) && (reg != 11 || value <= 7) &&
        ((reg != 12 && reg != 15) || value <= 1) && reg != 13 && reg != 14;
}

int crisp_max7219_write(const struct crisp_spi_bus *bus, int reg, int value)
{
    unsigned char frame[2];
    if (!valid_command(bus, reg, value)) return -1;
    frame[0] = (unsigned char)reg;
    frame[1] = (unsigned char)value;
    return bus->transfer(bus->context, frame, 0, 2);
}

int crisp_max7219_chain_write(const struct crisp_spi_bus *bus, int devices, int device,
    int reg, int value)
{
    unsigned char frame[2 * CRISP_MAX7219_CHAIN_MAX_DEVICES];
    int chip, i = 0;
    if (devices < 1 || devices > CRISP_MAX7219_CHAIN_MAX_DEVICES ||
        device < CRISP_MAX7219_CHAIN_ALL || device >= devices || !valid_command(bus, reg, value))
        return -1;
    for (chip = devices - 1; chip >= 0; --chip) {
        if (device == chip || device == CRISP_MAX7219_CHAIN_ALL) {
            frame[i++] = (unsigned char)reg;
            frame[i++] = (unsigned char)value;
        } else {
            frame[i++] = 0;
            frame[i++] = 0;
        }
    }
    return bus->transfer(bus->context, frame, 0, i);
}

int crisp_max7219_chain_init(const struct crisp_spi_bus *bus, int devices, int intensity)
{
    static const unsigned char registers[] = {12, 15, 9, 11, 10, 1, 2, 3, 4, 5, 6, 7, 8, 12};
    static const unsigned char data[] = {0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1};
    int i, status;
    if (intensity < 0 || intensity > 15)
        return -1;
    for (i = 0; i < (int)sizeof(registers); ++i) {
        status = crisp_max7219_chain_write(bus, devices, CRISP_MAX7219_CHAIN_ALL,
            registers[i], registers[i] == 10 ? intensity : data[i]);
        if (status)
            return status;
    }
    return 0;
}

int crisp_max7219_init(const struct crisp_spi_bus *bus, int intensity)
{
    return crisp_max7219_chain_init(bus, 1, intensity);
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
