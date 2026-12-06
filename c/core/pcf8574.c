/* SPDX-License-Identifier: MIT */
#include <crisp/pcf8574.h>

static int address_valid(int address)
{
    return (address >= 0x20 && address <= 0x27) ||
        (address >= 0x38 && address <= 0x3f);
}

int crisp_pcf8574_address(int straps, int variant)
{
    if (straps < 0 || straps > 7 || variant < 0 || variant > 1)
        return -1;
    return (variant ? 0x38 : 0x20) + straps;
}

int crisp_pcf8574_write(const struct crisp_i2c_byte_bus *bus, int address, int octet)
{
    if (!bus || !bus->write_byte || !address_valid(address) || octet < 0 || octet > 255)
        return -1;
    return bus->write_byte(bus->context, address, octet);
}

int crisp_pcf8574_read(const struct crisp_i2c_byte_bus *bus, int address)
{
    int value;
    if (!bus || !bus->read_byte || !address_valid(address))
        return -1;
    value = bus->read_byte(bus->context, address);
    return value > 255 ? -1 : value;
}
