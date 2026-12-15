/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include "crisp/mfrc522.h"

struct exchange {
    unsigned char tx_size, tx_tail, rx_size, irq, error, rx_tail;
    unsigned char tx[9], rx[5];
};

/* Register writes, FIFO contents and reply CRC are checked against wire data. */
#define REQA(a, b) {1, 7, 2, 0x20, 0, 0, {0x26}, {a, b}}
#define HALT {4, 0, 0, 1, 0, 0, {0x50, 0, 0x57, 0xcd}, {0}}
#define CASCADE_ONE \
    {2, 0, 5, 0x20, 0, 0, {0x93,0x20}, {0x88,0x04,0x31,0x42,0xff}}, \
    {9, 0, 3, 0x20, 0, 0, {0x93,0x70,0x88,0x04,0x31,0x42,0xff,0xd9,0xdd}, {4,0xda,0x17}}

static const struct exchange single[] = {
    REQA(4, 0),
    {2, 0, 5, 0x20, 0, 0, {0x93,0x20}, {0x21,0x32,0x43,0x54,4}},
    {9, 0, 3, 0x20, 0, 0, {0x93,0x70,0x21,0x32,0x43,0x54,4,0x6c,0xdc}, {8,0xb6,0xdd}},
    HALT
};

static const struct exchange double_uid[] = {
    REQA(0x44, 0), CASCADE_ONE,
    {2, 0, 5, 0x20, 0, 0, {0x95,0x20}, {0x53,0x64,0x75,0x86,0xc4}},
    {9, 0, 3, 0x20, 0, 0, {0x95,0x70,0x53,0x64,0x75,0x86,0xc4,0xa6,0xe3}, {0,0xfe,0x51}},
    HALT
};

static const struct exchange triple_uid[] = {
    REQA(0x84, 0), CASCADE_ONE,
    {2, 0, 5, 0x20, 0, 0, {0x95,0x20}, {0x88,0x53,0x64,0x75,0xca}},
    {9, 0, 3, 0x20, 0, 0, {0x95,0x70,0x88,0x53,0x64,0x75,0xca,0xf9,0x20}, {4,0xda,0x17}},
    {2, 0, 5, 0x20, 0, 0, {0x97,0x20}, {0x88,0xa7,0xb8,0xc9,0x5e}},
    {9, 0, 3, 0x20, 0, 0, {0x97,0x70,0x88,0xa7,0xb8,0xc9,0x5e,0x4a,0x79}, {0x20,0xfc,0x70}},
    HALT
};

static const struct exchange no_tag[] = {{1, 7, 0, 1, 0, 0, {0x26}, {0}}};
static const struct exchange host_timeout[] = {{1, 7, 0, 0, 0, 0, {0x26}, {0}}};
static const struct exchange collision[] = {{1, 7, 0, 2, 8, 0, {0x26}, {0}}};
static const struct exchange bad_bits[] = {{1, 7, 2, 0x20, 0, 2, {0x26}, {4,0}}};
static const struct exchange bad_bcc[] = {
    REQA(4, 0),
    {2, 0, 5, 0x20, 0, 0, {0x93,0x20}, {0x21,0x32,0x43,0x54,0}}
};
static const struct exchange bad_sak[] = {
    REQA(4, 0),
    {2, 0, 5, 0x20, 0, 0, {0x93,0x20}, {0x21,0x32,0x43,0x54,4}},
    {9, 0, 3, 0x20, 0, 0, {0x93,0x70,0x21,0x32,0x43,0x54,4,0x6c,0xdc}, {8,0,0}}
};
static const struct exchange invalid_cascade[] = {
    REQA(4, 0),
    {2, 0, 5, 0x20, 0, 0, {0x93,0x20}, {0x21,0x32,0x43,0x54,4}},
    {9, 0, 3, 0x20, 0, 0, {0x93,0x70,0x21,0x32,0x43,0x54,4,0x6c,0xdc}, {4,0xda,0x17}}
};
static const struct exchange lost_tag[] = {
    REQA(4, 0),
    {2, 0, 0, 1, 0, 0, {0x93,0x20}, {0}}
};

struct simulated {
    unsigned char reg[64], fifo[9];
    int tx_size, rx_pos, steps, next, fail_io;
    unsigned long elapsed_us;
    const struct exchange *script;
    const struct exchange *reply;
};

static int fake_transfer(void *context, const unsigned char *tx, unsigned char *rx, int size)
{
    struct simulated *model = context;
    int reg = (tx[0] & 0x7e) >> 1;
    unsigned char value;
    assert(size == 2 && !(tx[0] & 1));
    if (model->fail_io) return -1;
    if (tx[0] & 0x80) {
        assert(rx && !tx[1]);
        value = model->reg[reg];
        if (reg == 9) {
            assert(model->reply && model->rx_pos < model->reply->rx_size);
            value = model->reply->rx[model->rx_pos++];
        }
        rx[0] = 0;
        rx[1] = value;
    } else {
        assert(!rx);
        value = tx[1];
        model->reg[reg] = value;
        if (reg == 1 && value == 0x0f) model->reg[1] = 0;
        if (reg == 9) {
            assert(model->tx_size < (int)sizeof model->fifo);
            model->fifo[model->tx_size++] = value;
        }
        if (reg == 10 && value == 0x80) model->tx_size = 0;
        if (reg == 4 && value == 0x7f) model->reg[4] = 0;
        if (reg == 13 && (value & 0x80)) {
            const struct exchange *step;
            assert(model->next < model->steps && model->reg[1] == 0x0c);
            step = &model->script[model->next++];
            assert((value & 7) == step->tx_tail);
            assert(step->tx_size == model->tx_size);
            assert(memcmp(step->tx, model->fifo, step->tx_size) == 0);
            model->reply = step;
            model->rx_pos = 0;
            model->reg[4] = step->irq;
            model->reg[6] = step->error;
            model->reg[10] = step->rx_size;
            model->reg[12] = step->rx_tail;
        }
    }
    return 0;
}

static void fake_delay(void *context, unsigned int us)
{
    struct simulated *model = context;
    model->elapsed_us += us;
}

static void run(struct crisp_mfrc522 *reader, const struct exchange *script, int steps,
                int expected, struct crisp_mfrc522_tag *tag)
{
    struct simulated *model = reader->spi.context;
    unsigned char saved[sizeof *tag];
    memcpy(saved, tag, sizeof saved);
    model->script = script;
    model->steps = steps;
    model->next = 0;
    assert(crisp_mfrc522_poll(reader, tag) == expected);
    assert(model->next == model->steps && model->reg[1] == 0);
    if (expected != CRISP_MFRC522_TAG) assert(memcmp(saved, tag, sizeof saved) == 0);
}

#define RUN(script, result) run(&reader, script, sizeof script / sizeof script[0], result, &tag)

int main(void)
{
    struct crisp_mfrc522 reader;
    struct simulated model;
    struct crisp_mfrc522_tag tag;
    static const unsigned char uid4[] = {0x21,0x32,0x43,0x54};
    static const unsigned char uid7[] = {0x04,0x31,0x42,0x53,0x64,0x75,0x86};
    static const unsigned char uid10[] = {0x04,0x31,0x42,0x53,0x64,0x75,0x88,0xa7,0xb8,0xc9};
    memset(&model, 0, sizeof model);
    memset(&tag, 0xcd, sizeof tag);
    reader.spi.context = &model;
    reader.spi.transfer = fake_transfer;
    reader.delay_us = fake_delay;
    reader.version = 0;
    assert(crisp_mfrc522_poll(&reader, &tag) == CRISP_MFRC522_INVALID);
    model.reg[0x37] = 0xff;
    assert(crisp_mfrc522_init(&reader) == CRISP_MFRC522_UNSUPPORTED && !reader.version);
    model.reg[0x37] = 0x92;
    assert(crisp_mfrc522_init(&reader) == CRISP_MFRC522_OK && reader.version == 0x92);
    assert(model.reg[0x14] == 3 && model.reg[0x2a] == 0x80 && model.reg[0x2b] == 169);
    assert(model.reg[0x2c] == 3 && model.reg[0x2d] == 232);
    RUN(single, CRISP_MFRC522_TAG);
    assert(tag.uid_length == 4 && tag.sak == 8 && !memcmp(tag.uid, uid4, 4));
    assert(crisp_mfrc522_type_hint(&tag) == CRISP_MFRC522_CLASSIC_1K_COMPATIBLE);
    RUN(no_tag, CRISP_MFRC522_OK);
    RUN(double_uid, CRISP_MFRC522_TAG);
    assert(tag.uid_length == 7 && !tag.sak && !memcmp(tag.uid, uid7, 7));
    assert(crisp_mfrc522_type_hint(&tag) == CRISP_MFRC522_ULTRALIGHT_OR_NTAG);
    RUN(triple_uid, CRISP_MFRC522_TAG);
    assert(tag.uid_length == 10 && tag.sak == 0x20 && !memcmp(tag.uid, uid10, 10));
    assert(crisp_mfrc522_type_hint(&tag) == CRISP_MFRC522_ISO_DEP);
    RUN(collision, CRISP_MFRC522_COLLISION);
    RUN(host_timeout, CRISP_MFRC522_TIMEOUT);
    RUN(lost_tag, CRISP_MFRC522_TIMEOUT);
    RUN(bad_bcc, CRISP_MFRC522_FRAME);
    RUN(bad_sak, CRISP_MFRC522_FRAME);
    RUN(bad_bits, CRISP_MFRC522_FRAME);
    RUN(invalid_cascade, CRISP_MFRC522_FRAME);
    model.fail_io = 1;
    assert(crisp_mfrc522_poll(&reader, &tag) == CRISP_MFRC522_IO);
    return 0;
}
