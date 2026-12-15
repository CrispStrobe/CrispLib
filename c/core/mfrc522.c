/* SPDX-License-Identifier: MIT */
#include "crisp/mfrc522.h"

enum {
    COMMAND = 0x01, COM_IRQ = 0x04, ERROR = 0x06, FIFO_DATA = 0x09,
    FIFO_LEVEL = 0x0a, CONTROL = 0x0c, FRAMING = 0x0d, COLLISION = 0x0e,
    MODE = 0x11, TX_MODE = 0x12, RX_MODE = 0x13, TX_CONTROL = 0x14,
    TX_ASK = 0x15, T_MODE = 0x2a, T_PRESCALER = 0x2b,
    T_RELOAD_HIGH = 0x2c, T_RELOAD_LOW = 0x2d, VERSION = 0x37,
    IDLE = 0, TRANSCEIVE = 0x0c, SOFT_RESET = 0x0f,
    IRQ_TIMER = 1, IRQ_ERROR = 2, IRQ_IDLE = 0x10, IRQ_RX = 0x20,
    NO_REPLY = 2
};

static int transfer(const struct crisp_mfrc522 *reader, const unsigned char *tx,
                    unsigned char *rx, int size)
{
    return reader->spi.transfer(reader->spi.context, tx, rx, size) ? CRISP_MFRC522_IO : 0;
}

static int write_register(const struct crisp_mfrc522 *reader, int reg, int value)
{
    unsigned char tx[2];
    tx[0] = (unsigned char)(reg << 1);
    tx[1] = (unsigned char)value;
    return transfer(reader, tx, 0, 2);
}

static int read_register(const struct crisp_mfrc522 *reader, int reg, unsigned char *value)
{
    unsigned char tx[2], rx[2];
    int status;
    tx[0] = (unsigned char)(0x80 | (reg << 1));
    tx[1] = 0;
    status = transfer(reader, tx, rx, 2);
    if (!status) *value = rx[1];
    return status;
}

static unsigned int crc_a(const unsigned char *bytes, int length)
{
    unsigned int crc = 0x6363u;
    int bit;
    while (length-- > 0) {
        crc ^= *bytes++;
        for (bit = 0; bit < 8; ++bit)
            crc = (crc >> 1) ^ ((crc & 1u) ? 0x8408u : 0u);
    }
    return crc;
}

static void append_crc(unsigned char *bytes, int length)
{
    unsigned int crc = crc_a(bytes, length);
    bytes[length] = (unsigned char)crc;
    bytes[length + 1] = (unsigned char)(crc >> 8);
}

int crisp_mfrc522_init(struct crisp_mfrc522 *reader)
{
    static const unsigned char config[][2] = {
        {TX_MODE, 0}, {RX_MODE, 0}, {TX_ASK, 0x40}, {MODE, 0x3d},
        /* Start the timer at end of TX. 13.56 MHz / 339 = 40 kHz, 25 ms. */
        {T_MODE, 0x80}, {T_PRESCALER, 169}, {T_RELOAD_HIGH, 3}, {T_RELOAD_LOW, 232}
    };
    unsigned char value, version;
    int i, status;
    if (!reader) return CRISP_MFRC522_INVALID;
    reader->version = 0;
    if (!reader->spi.transfer || !reader->delay_us) return CRISP_MFRC522_INVALID;

    reader->delay_us(reader->spi.context, 5000u);
    status = write_register(reader, COMMAND, SOFT_RESET);
    if (status) return status;
    for (i = 0; i < 10; ++i) {
        reader->delay_us(reader->spi.context, 5000u);
        status = read_register(reader, COMMAND, &value);
        if (status) return status;
        if (value == 0xff) return CRISP_MFRC522_UNSUPPORTED;
        if (!(value & 0x10)) break;
    }
    if (i == 10) return CRISP_MFRC522_TIMEOUT;
    status = read_register(reader, VERSION, &version);
    if (status) return status;
    if (version != 0x88 && (version < 0x90 || version > 0x92))
        return CRISP_MFRC522_UNSUPPORTED;

    for (i = 0; i < (int)(sizeof config / sizeof config[0]); ++i) {
        status = write_register(reader, config[i][0], config[i][1]);
        if (status) return status;
    }
    status = read_register(reader, TX_CONTROL, &value);
    if (!status) status = write_register(reader, TX_CONTROL, value | 3);
    if (status) return status;
    reader->delay_us(reader->spi.context, 5000u);
    reader->version = version;
    return CRISP_MFRC522_OK;
}

static int wait_irq(struct crisp_mfrc522 *reader)
{
    unsigned char irq, error;
    int i, status;
    /* The on-chip timer reports no RF response. Bound the host loop as well. */
    for (i = 0; i < 200; ++i) {
        status = read_register(reader, COM_IRQ, &irq);
        if (status) return status;
        if (irq & (IRQ_RX | IRQ_IDLE | IRQ_ERROR)) {
            status = read_register(reader, ERROR, &error);
            if (status) return status;
            if (error & 0xd0) return CRISP_MFRC522_FAULT;
            if (error & 8) return CRISP_MFRC522_COLLISION;
            if (error & 7) return CRISP_MFRC522_FRAME;
            if (irq & IRQ_RX) return CRISP_MFRC522_OK;
            if (irq & IRQ_ERROR) return CRISP_MFRC522_FAULT;
        }
        if (irq & IRQ_TIMER) return NO_REPLY;
        reader->delay_us(reader->spi.context, 250u);
    }
    return CRISP_MFRC522_TIMEOUT;
}

static int transceive(struct crisp_mfrc522 *reader, const unsigned char *tx,
                      int tx_size, int tx_tail_bits, unsigned char *rx, int rx_size)
{
    unsigned char count, control;
    int i, status, stop_status;
    status = write_register(reader, COMMAND, IDLE);
    if (!status) status = write_register(reader, COM_IRQ, 0x7f);
    if (!status) status = write_register(reader, FIFO_LEVEL, 0x80);
    for (i = 0; i < tx_size && !status; ++i)
        status = write_register(reader, FIFO_DATA, tx[i]);
    if (!status) status = write_register(reader, FRAMING, tx_tail_bits);
    if (!status) status = write_register(reader, COMMAND, TRANSCEIVE);
    if (!status) status = write_register(reader, FRAMING, 0x80 | tx_tail_bits);
    if (!status) status = wait_irq(reader);
    if (!status) status = read_register(reader, FIFO_LEVEL, &count);
    if (!status) status = read_register(reader, CONTROL, &control);
    if (!status && ((count & 0x7f) != rx_size || (control & 7))) status = CRISP_MFRC522_FRAME;
    for (i = 0; i < rx_size && !status; ++i)
        status = read_register(reader, FIFO_DATA, &rx[i]);
    stop_status = write_register(reader, COMMAND, IDLE);
    if (stop_status) return stop_status;
    stop_status = write_register(reader, CONTROL, 0x80); /* Stop the timer. */
    return stop_status ? stop_status : status;
}

static int select_level(struct crisp_mfrc522 *reader, unsigned char selector,
                        unsigned char *bytes, unsigned char *sak)
{
    unsigned char frame[9], reply[3];
    unsigned int crc;
    int i, status;
    frame[0] = selector;
    frame[1] = 0x20;
    status = transceive(reader, frame, 2, 0, bytes, 5);
    if (status) return status == NO_REPLY ? CRISP_MFRC522_TIMEOUT : status;
    if ((bytes[0] ^ bytes[1] ^ bytes[2] ^ bytes[3]) != bytes[4])
        return CRISP_MFRC522_FRAME;
    frame[1] = 0x70;
    for (i = 0; i < 5; ++i) frame[i + 2] = bytes[i];
    append_crc(frame, 7);
    status = transceive(reader, frame, sizeof frame, 0, reply, sizeof reply);
    if (status) return status == NO_REPLY ? CRISP_MFRC522_TIMEOUT : status;
    crc = crc_a(reply, 1);
    if (reply[1] != (unsigned char)crc || reply[2] != (unsigned char)(crc >> 8))
        return CRISP_MFRC522_FRAME;
    *sak = reply[0];
    return CRISP_MFRC522_OK;
}

int crisp_mfrc522_poll(struct crisp_mfrc522 *reader, struct crisp_mfrc522_tag *tag)
{
    static const unsigned char selectors[] = {0x93, 0x95, 0x97};
    const unsigned char request = 0x26;
    struct crisp_mfrc522_tag detected;
    unsigned char level_uid[5], halt[4];
    int status, level, more, i, start;
    if (!reader || !reader->version || !reader->spi.transfer || !reader->delay_us || !tag)
        return CRISP_MFRC522_INVALID;
    detected.uid_length = 0;
    status = read_register(reader, COLLISION, &level_uid[0]);
    if (!status) status = write_register(reader, COLLISION, level_uid[0] & 0x7f);
    if (!status) status = transceive(reader, &request, 1, 7, detected.atqa, 2);
    if (status) return status == NO_REPLY ? CRISP_MFRC522_OK : status;

    for (level = 0; level < 3; ++level) {
        status = select_level(reader, selectors[level], level_uid, &detected.sak);
        if (status) return status;
        more = (detected.sak & 4) != 0;
        start = level < 2 && level_uid[0] == 0x88;
        if (more != start) return CRISP_MFRC522_FRAME;
        for (i = start; i < 4; ++i) detected.uid[detected.uid_length++] = level_uid[i];
        if (!more) break;
    }
    /* A halted tag stops answering REQA until it leaves the field. */
    halt[0] = 0x50;
    halt[1] = 0;
    append_crc(halt, 2);
    status = transceive(reader, halt, sizeof halt, 0, 0, 0);
    if (status != NO_REPLY) return status ? status : CRISP_MFRC522_FRAME;
    for (i = 0; i < CRISP_MFRC522_UID_MAX; ++i)
        tag->uid[i] = i < detected.uid_length ? detected.uid[i] : 0;
    tag->uid_length = detected.uid_length;
    tag->atqa[0] = detected.atqa[0];
    tag->atqa[1] = detected.atqa[1];
    tag->sak = detected.sak;
    return CRISP_MFRC522_TAG;
}

enum crisp_mfrc522_type crisp_mfrc522_type_hint(const struct crisp_mfrc522_tag *tag)
{
    if (!tag) return CRISP_MFRC522_TYPE_A;
    if (tag->sak & 0x20) return CRISP_MFRC522_ISO_DEP;
    if (tag->sak == 0x08) return CRISP_MFRC522_CLASSIC_1K_COMPATIBLE;
    if (tag->sak == 0x18) return CRISP_MFRC522_CLASSIC_4K_COMPATIBLE;
    if (!tag->sak && tag->uid_length == 7 && tag->atqa[0] == 0x44 && !tag->atqa[1])
        return CRISP_MFRC522_ULTRALIGHT_OR_NTAG;
    return CRISP_MFRC522_TYPE_A;
}
