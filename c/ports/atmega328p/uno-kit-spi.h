/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_SPI_H
#define CRISP_UNO_KIT_SPI_H

/* Native Uno fixed-pin SPI shared by the kit's RF24 and RFID adapters.
 * Use ATmega328P data-space addresses for both avr-gcc and ACK AVR. */
#define UNO_KIT_REG8(address) (*(volatile unsigned char *)(address))
#define UNO_KIT_DDR_B UNO_KIT_REG8(0x24)
#define UNO_KIT_PORT_B UNO_KIT_REG8(0x25)
#define UNO_KIT_SPI_CONTROL UNO_KIT_REG8(0x4c)
#define UNO_KIT_SPI_STATUS UNO_KIT_REG8(0x4d)
#define UNO_KIT_SPI_DATA UNO_KIT_REG8(0x4e)
#define UNO_KIT_TIMER1_LOW UNO_KIT_REG8(0x84)
#define UNO_KIT_TIMER1_HIGH UNO_KIT_REG8(0x85)

#define UNO_KIT_AUX_PIN 0x02
#define UNO_KIT_SELECT_PIN 0x04
#define UNO_KIT_MOSI_PIN 0x08
#define UNO_KIT_MISO_PIN 0x10
#define UNO_KIT_CLOCK_PIN 0x20

static unsigned short uno_kit_timer_ticks(void)
{
    unsigned short low = UNO_KIT_TIMER1_LOW;
    return (unsigned short)(low | (unsigned short)UNO_KIT_TIMER1_HIGH << 8);
}

static void uno_kit_spi_delay_us(void *context, unsigned int us)
{
    unsigned short start, slice;
    (void)context;
    while (us) {
        slice = us > 10000u ? 10000u : (unsigned short)us;
        start = uno_kit_timer_ticks();
        while ((unsigned short)(uno_kit_timer_ticks() - start) < 2u * slice) {}
        us -= slice;
    }
}

static int uno_kit_spi_transfer(void *context, const unsigned char *tx, unsigned char *rx, int size)
{
    unsigned char received;
    int i, tries;
    (void)context;
    UNO_KIT_PORT_B &= (unsigned char)~UNO_KIT_SELECT_PIN;
    for (i = 0; i < size; ++i) {
        UNO_KIT_SPI_DATA = tx[i];
        for (tries = 0; tries < 1000 && !(UNO_KIT_SPI_STATUS & 0x80); ++tries) {}
        if (tries == 1000) {
            UNO_KIT_PORT_B |= UNO_KIT_SELECT_PIN;
            return -1;
        }
        received = UNO_KIT_SPI_DATA;
        if (rx) rx[i] = received;
    }
    UNO_KIT_PORT_B |= UNO_KIT_SELECT_PIN;
    return 0;
}

static void uno_kit_spi_begin(void)
{
    UNO_KIT_PORT_B = (unsigned char)((UNO_KIT_PORT_B | UNO_KIT_SELECT_PIN) &
        ~(UNO_KIT_AUX_PIN | UNO_KIT_MISO_PIN | UNO_KIT_CLOCK_PIN));
    UNO_KIT_DDR_B = (unsigned char)((UNO_KIT_DDR_B | UNO_KIT_AUX_PIN | UNO_KIT_SELECT_PIN |
        UNO_KIT_MOSI_PIN | UNO_KIT_CLOCK_PIN) & ~UNO_KIT_MISO_PIN);
    UNO_KIT_SPI_CONTROL = 0x50; /* Enable master, mode 0, MSB first, clock / 4. */
    UNO_KIT_SPI_STATUS = 0;
    (void)UNO_KIT_SPI_STATUS;
    (void)UNO_KIT_SPI_DATA;
}

#endif
