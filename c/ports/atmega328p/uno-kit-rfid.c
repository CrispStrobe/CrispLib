/* SPDX-License-Identifier: MIT */
#include <crisp/mfrc522.h>
#include <crisp/uno_kit_rfid.h>

/* ATmega328P data-space addresses, shared by avr-gcc and the ACK probe. */
#define REG8(address) (*(volatile unsigned char *)(address))
#define DDR_B REG8(0x24)
#define PORT_B REG8(0x25)
#define SPI_CONTROL REG8(0x4c)
#define SPI_STATUS REG8(0x4d)
#define SPI_DATA REG8(0x4e)
#define TIMER1_LOW REG8(0x84)
#define TIMER1_HIGH REG8(0x85)

#define RESET_PIN 0x02
#define SELECT_PIN 0x04
#define MOSI_PIN 0x08
#define MISO_PIN 0x10
#define CLOCK_PIN 0x20

static struct crisp_mfrc522 reader;
static struct crisp_mfrc522_tag tag;
static int tag_ready;

static unsigned short timer_ticks(void)
{
    unsigned short low = TIMER1_LOW;
    return (unsigned short)(low | (unsigned short)TIMER1_HIGH << 8);
}

static void delay_us(void *context, unsigned int us)
{
    unsigned short start, slice;
    (void)context;
    while (us) {
        slice = us > 10000u ? 10000u : (unsigned short)us;
        start = timer_ticks();
        while ((unsigned short)(timer_ticks() - start) < 2u * slice) {}
        us -= slice;
    }
}

static int transfer(void *context, const unsigned char *tx, unsigned char *rx, int size)
{
    unsigned char received;
    int i, tries;
    (void)context;
    PORT_B &= (unsigned char)~SELECT_PIN;
    for (i = 0; i < size; ++i) {
        SPI_DATA = tx[i];
        for (tries = 0; tries < 1000 && !(SPI_STATUS & 0x80); ++tries) {}
        if (tries == 1000) {
            PORT_B |= SELECT_PIN;
            return -1;
        }
        received = SPI_DATA;
        if (rx) rx[i] = received;
    }
    PORT_B |= SELECT_PIN;
    return 0;
}

int clmfrc522begin(void)
{
    tag_ready = 0;
    PORT_B = (unsigned char)((PORT_B | SELECT_PIN) & ~(RESET_PIN | MISO_PIN | CLOCK_PIN));
    DDR_B = (unsigned char)((DDR_B | RESET_PIN | SELECT_PIN | MOSI_PIN | CLOCK_PIN) & ~MISO_PIN);
    delay_us(0, 1000);
    PORT_B |= RESET_PIN;
    SPI_CONTROL = 0x50; /* Enable master, mode 0, MSB first, clock / 4. */
    SPI_STATUS = 0;
    (void)SPI_STATUS;
    (void)SPI_DATA;
    reader.spi.context = 0;
    reader.spi.transfer = transfer;
    reader.delay_us = delay_us;
    return crisp_mfrc522_init(&reader);
}

int clmfrc522version(void) { return reader.version ? reader.version : CRISP_MFRC522_INVALID; }

int clmfrc522poll(void)
{
    int status = crisp_mfrc522_poll(&reader, &tag);
    tag_ready = status == CRISP_MFRC522_TAG;
    return status;
}

int clmfrc522uidlength(void) { return tag_ready ? tag.uid_length : CRISP_MFRC522_INVALID; }

int clmfrc522uidbyte(int index)
{
    if (!tag_ready || index < 0 || index >= tag.uid_length) return CRISP_MFRC522_INVALID;
    return tag.uid[index];
}

int clmfrc522atqabyte(int index)
{
    if (!tag_ready || index < 0 || index > 1) return CRISP_MFRC522_INVALID;
    return tag.atqa[index];
}

int clmfrc522sak(void) { return tag_ready ? tag.sak : CRISP_MFRC522_INVALID; }

int clmfrc522type(void)
{
    if (!tag_ready) return CRISP_MFRC522_INVALID;
    return (int)crisp_mfrc522_type_hint(&tag);
}
