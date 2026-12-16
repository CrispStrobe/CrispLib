/* SPDX-License-Identifier: MIT */
#include <crisp/mfrc522.h>
#include <crisp/uno_kit_rfid.h>

#include "uno-kit-spi.h"

static struct crisp_mfrc522 reader;
static struct crisp_mfrc522_tag tag;
static int tag_ready;

int clmfrc522begin(void)
{
    tag_ready = 0;
    uno_kit_spi_begin();
    uno_kit_timer_wait_us(0, 1000);
    UNO_KIT_PORT_B |= UNO_KIT_AUX_PIN;
    reader.spi.context = 0;
    reader.spi.transfer = uno_kit_spi_transfer;
    reader.delay_us = uno_kit_timer_wait_us;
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
