/* SPDX-License-Identifier: MIT */
#ifndef CRISP_MFRC522_H
#define CRISP_MFRC522_H

#include "crisp/spi_peripherals.h"

#define CRISP_MFRC522_UID_MAX 10

struct crisp_mfrc522 {
    struct crisp_spi_bus spi;
    void (*delay_us)(void *context, unsigned int us);
    unsigned char version;
};

struct crisp_mfrc522_tag {
    unsigned char uid[CRISP_MFRC522_UID_MAX];
    unsigned char uid_length;
    unsigned char atqa[2]; /* Wire order, low byte first. */
    unsigned char sak;    /* Final select acknowledgment. */
};

enum crisp_mfrc522_status {
    CRISP_MFRC522_OK = 0,
    CRISP_MFRC522_TAG = 1,
    CRISP_MFRC522_INVALID = -1,
    CRISP_MFRC522_IO = -2,
    CRISP_MFRC522_UNSUPPORTED = -3,
    CRISP_MFRC522_TIMEOUT = -4,
    CRISP_MFRC522_FRAME = -5,
    CRISP_MFRC522_COLLISION = -6,
    CRISP_MFRC522_FAULT = -7
};

enum crisp_mfrc522_type {
    CRISP_MFRC522_TYPE_A,
    CRISP_MFRC522_CLASSIC_1K_COMPATIBLE,
    CRISP_MFRC522_CLASSIC_4K_COMPATIBLE,
    CRISP_MFRC522_ULTRALIGHT_OR_NTAG,
    CRISP_MFRC522_ISO_DEP
};

/* Start with reset deasserted and a zero version. Configure SPI mode 0,
 * MSB first, with one active-low select pulse per bus transfer. The delay
 * callback uses the SPI context. Init returns OK or a negative status. */
int crisp_mfrc522_init(struct crisp_mfrc522 *reader);

/* Read one newly presented Type A tag, supporting 4-, 7- and 10-byte UIDs.
 * Returns TAG and updates *tag, OK if no new tag replies, or a negative
 * status. On success the tag enters HALT and can be read again after
 * removal and re-presentation. Separate tags if their replies collide.
 * On error, the caller's tag structure is unchanged. */
int crisp_mfrc522_poll(struct crisp_mfrc522 *reader, struct crisp_mfrc522_tag *tag);

/* An identification hint from ATQA and SAK. Tag families can share these
 * values. A UID or type hint does not authenticate a tag. */
enum crisp_mfrc522_type crisp_mfrc522_type_hint(const struct crisp_mfrc522_tag *tag);

#endif
