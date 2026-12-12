/* SPDX-License-Identifier: MIT */
#ifndef CRISP_MICROBIT_SENSOR_CONSOLE_H
#define CRISP_MICROBIT_SENSOR_CONSOLE_H

#define UART(offset) (*(volatile unsigned long *)(0x40002000UL + (offset)))

static void sensor_console_init(void)
{
    UART(0x500) = 0;
    UART(0x50c) = 6; /* P0.06 leads to the USB interface. */
    UART(0x524) = 0x01d7e000UL; /* 115200 baud */
    UART(0x56c) = 0; /* 8N1 */
    UART(0x500) = 4; /* Legacy UART mode */
    UART(0x008) = 1; /* STARTTX */
}

static void sensor_console_byte(unsigned char value)
{
    UART(0x11c) = 0;
    UART(0x51c) = value;
    while (!UART(0x11c)) {}
}

#endif
