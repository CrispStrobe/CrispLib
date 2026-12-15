/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <limits.h>
#include <string.h>

#include "crisp/ir_nec.h"

static void frame_pulses(const unsigned char wire[4], unsigned int *pulses)
{
    unsigned int bit;
    pulses[0] = 9000;
    pulses[1] = 4500;
    for (bit = 0; bit < 32; ++bit) {
        pulses[2 + bit * 2] = 560;
        pulses[3 + bit * 2] = wire[bit / 8] & (1U << (bit % 8)) ? 1690 : 560;
    }
    pulses[66] = 560;
}

static void test_decode(void)
{
    unsigned int pulses[CRISP_IR_NEC_PULSES];
    const unsigned int repeat[] = {8980, 2260, 585};
    const unsigned char power[] = {0, 255, 0x45, 0xba};
    const unsigned char extended[] = {0x34, 0x12, 0x46, 0xb9};
    const unsigned char corrupt[] = {0, 255, 0x45, 0xab};
    struct crisp_ir_nec_frame out = {0xeeee, 0xdd, 0};

    assert(crisp_ir_nec_decode(0, 67, &out) == CRISP_IR_NEC_INVALID);
    assert(crisp_ir_nec_decode(repeat, 0, &out) == CRISP_IR_NEC_INVALID);
    assert(crisp_ir_nec_decode(repeat, 3, 0) == CRISP_IR_NEC_INVALID);
    assert(crisp_ir_nec_decode(repeat, 3, &out) == CRISP_IR_NEC_REPEAT);
    assert(out.address == 0xeeee && out.command == 0xdd);

    frame_pulses(power, pulses);
    pulses[2] = 730;
    pulses[3] = 400;
    assert(crisp_ir_nec_decode(pulses, 67, &out) == CRISP_IR_NEC_FRAME);
    assert(out.address == 0 && out.command == 0x45 && !out.extended);
    assert(strcmp(crisp_ir_elegoo_button(&out), "POWER") == 0);
    assert(crisp_ir_nec_decode(pulses, 66, &out) == CRISP_IR_NEC_INVALID);
    assert(crisp_ir_nec_decode(pulses, 68, &out) == CRISP_IR_NEC_INVALID);
    pulses[49] = 1000;
    assert(crisp_ir_nec_decode(pulses, 67, &out) == CRISP_IR_NEC_INVALID);
    assert(out.address == 0 && out.command == 0x45);

    frame_pulses(extended, pulses);
    assert(crisp_ir_nec_decode(pulses, 67, &out) == CRISP_IR_NEC_FRAME);
    assert(out.address == 0x1234 && out.command == 0x46 && out.extended);
    assert(!crisp_ir_elegoo_button(&out));
    pulses[66] = 2300;
    assert(crisp_ir_nec_decode(pulses, 67, &out) == CRISP_IR_NEC_INVALID);
    frame_pulses(corrupt, pulses);
    assert(crisp_ir_nec_decode(pulses, 67, &out) == CRISP_IR_NEC_INVALID);
    assert(out.address == 0x1234 && out.command == 0x46);
}

static void test_receive(void)
{
    unsigned int pulses[CRISP_IR_NEC_PULSES];
    const unsigned int repeat[] = {9000, 2250, 560};
    const unsigned char key[] = {0, 255, 0x4a, 0xb5};
    struct crisp_ir_nec_receiver receiver = {{0, 0, 0}, 0, 0};
    struct crisp_ir_nec_frame out = {0, 0, 0};
    unsigned long time = ULONG_MAX - 10000UL;

    assert(crisp_ir_nec_receive(&receiver, repeat, 3, 90000, &out) == CRISP_IR_NEC_NONE);
    frame_pulses(key, pulses);
    assert(crisp_ir_nec_receive(&receiver, pulses, 67, time, &out) == CRISP_IR_NEC_FRAME);
    assert(strcmp(crisp_ir_elegoo_button(&out), "9") == 0);
    assert(crisp_ir_nec_receive(&receiver, repeat, 3, time + 500, &out) == CRISP_IR_NEC_NONE);
    time += 55000UL;
    assert(crisp_ir_nec_receive(&receiver, repeat, 3, time, &out) == CRISP_IR_NEC_REPEAT);
    assert(out.command == 0x4a && !out.extended);
    time += 110000UL;
    assert(crisp_ir_nec_receive(&receiver, repeat, 3, time, &out) == CRISP_IR_NEC_REPEAT);
    time += 150001UL;
    assert(crisp_ir_nec_receive(&receiver, repeat, 3, time, &out) == CRISP_IR_NEC_NONE);
    assert(!receiver.has_last);
    assert(crisp_ir_nec_receive(&receiver, repeat, 3, time + 60000UL, &out) == CRISP_IR_NEC_NONE);
}

static unsigned long feed(struct crisp_ir_nec_capture *capture, const unsigned int *pulses,
                          unsigned int count, unsigned long start)
{
    unsigned int i;
    int high = 0;
    crisp_ir_nec_capture_edge(capture, high, start);
    for (i = 0; i < count; ++i) {
        start += pulses[i];
        high = !high;
        crisp_ir_nec_capture_edge(capture, high, start);
    }
    return start;
}

static void test_capture(void)
{
    unsigned int pulses[CRISP_IR_NEC_PULSES];
    const unsigned int repeat[] = {8980, 2260, 585};
    const unsigned char power[] = {0, 255, 0x45, 0xba};
    const unsigned char later[] = {0, 255, 0x47, 0xb8};
    struct crisp_ir_nec_frame out = {0, 0, 0};
    struct crisp_ir_nec_capture capture;
    unsigned long time = ULONG_MAX - 10000UL;

    crisp_ir_nec_capture_begin(&capture, 1, time);
    assert(crisp_ir_nec_capture_read(&capture, &out) == CRISP_IR_NEC_NONE);
    frame_pulses(power, pulses);
    time = feed(&capture, pulses, 67, time);
    frame_pulses(later, pulses);
    time = feed(&capture, pulses, 67, time + 20000UL);
    assert(crisp_ir_nec_capture_read(&capture, &out) == CRISP_IR_NEC_FRAME);
    assert(out.command == 0x45);
    assert(crisp_ir_nec_capture_read(&capture, &out) == CRISP_IR_NEC_NONE);

    time = feed(&capture, pulses, 67, time + 20000UL);
    assert(crisp_ir_nec_capture_read(&capture, &out) == CRISP_IR_NEC_FRAME);
    assert(out.command == 0x47);
    time = feed(&capture, repeat, 3, time + 44000UL);
    assert(crisp_ir_nec_capture_read(&capture, &out) == CRISP_IR_NEC_REPEAT);
    assert(out.command == 0x47);
    feed(&capture, repeat, 3, time + 160000UL);
    assert(crisp_ir_nec_capture_read(&capture, &out) == CRISP_IR_NEC_NONE);
}

int main(void)
{
    test_decode();
    test_receive();
    test_capture();
    return 0;
}
