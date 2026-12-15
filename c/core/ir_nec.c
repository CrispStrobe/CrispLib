/* SPDX-License-Identifier: MIT */
#include "crisp/ir_nec.h"

#define NEC_REPEAT_MIN_US 20000UL
#define NEC_REPEAT_MAX_US 150000UL
#define NEC_FRAME_GAP_US 10000UL
#define NEC_REPEAT_SPACE_SPLIT_US 3100U

static int in_range(unsigned int value, unsigned int minimum, unsigned int maximum)
{
    return value >= minimum && value <= maximum;
}

static int short_pulse(unsigned int value)
{
    return in_range(value, 350, 850);
}

int crisp_ir_nec_decode(const volatile unsigned int *pulses, unsigned int count,
                        struct crisp_ir_nec_frame *frame)
{
    unsigned char octets[4] = {0, 0, 0, 0};
    unsigned int bit, offset, space;
    struct crisp_ir_nec_frame decoded;

    if (!pulses || !frame ||
        (count != CRISP_IR_NEC_PULSES && count != CRISP_IR_NEC_REPEAT_PULSES))
        return CRISP_IR_NEC_INVALID;
    if (!in_range(pulses[0], 6800, 11300) || !short_pulse(pulses[count - 1]))
        return CRISP_IR_NEC_INVALID;
    if (count == CRISP_IR_NEC_REPEAT_PULSES)
        return in_range(pulses[1], 1600, 2900) ? CRISP_IR_NEC_REPEAT : CRISP_IR_NEC_INVALID;
    if (!in_range(pulses[1], 3300, 5700))
        return CRISP_IR_NEC_INVALID;

    for (bit = 0; bit < 32; ++bit) {
        offset = 2 + bit * 2;
        space = pulses[offset + 1];
        if (!short_pulse(pulses[offset])) return CRISP_IR_NEC_INVALID;
        if (in_range(space, 1200, 2200))
            octets[bit / 8] |= (unsigned char)(1U << (bit % 8));
        else if (!short_pulse(space))
            return CRISP_IR_NEC_INVALID;
    }

    if ((octets[2] ^ octets[3]) != 255) return CRISP_IR_NEC_INVALID;
    decoded.address = octets[0];
    decoded.command = octets[2];
    decoded.extended = (unsigned char)((octets[0] ^ octets[1]) != 255);
    if (decoded.extended) decoded.address |= (unsigned int)octets[1] << 8;
    *frame = decoded;
    return CRISP_IR_NEC_FRAME;
}

int crisp_ir_nec_receive(struct crisp_ir_nec_receiver *receiver,
                         const volatile unsigned int *pulses, unsigned int count,
                         unsigned long end_us, struct crisp_ir_nec_frame *frame)
{
    int result;
    unsigned long gap;
    if (!receiver) return CRISP_IR_NEC_INVALID;
    result = crisp_ir_nec_decode(pulses, count, frame);
    if (result == CRISP_IR_NEC_FRAME) {
        receiver->last = *frame;
        receiver->has_last = 1;
    } else if (result == CRISP_IR_NEC_REPEAT) {
        gap = end_us - receiver->last_end_us;
        if (!receiver->has_last || gap < NEC_REPEAT_MIN_US || gap > NEC_REPEAT_MAX_US) {
            if (gap > NEC_REPEAT_MAX_US) receiver->has_last = 0;
            return CRISP_IR_NEC_NONE;
        }
        *frame = receiver->last;
    } else {
        return result;
    }
    receiver->last_end_us = end_us;
    return result;
}

void crisp_ir_nec_capture_begin(struct crisp_ir_nec_capture *capture, int high,
                               unsigned long now_us)
{
    capture->receiver.has_last = 0;
    capture->receiver.last_end_us = now_us;
    capture->last_edge_us = now_us - NEC_FRAME_GAP_US;
    capture->high = (unsigned char)(high != 0);
    capture->recording = capture->ready = 0;
    capture->count = 0;
}

void crisp_ir_nec_capture_edge(struct crisp_ir_nec_capture *capture, int high,
                              unsigned long now_us)
{
    unsigned long width;
    unsigned int count;
    high = high != 0;
    if (high == capture->high) return;
    capture->high = (unsigned char)high;
    width = now_us - capture->last_edge_us;
    capture->last_edge_us = now_us;
    if (capture->ready) return;

    if (!high && width >= NEC_FRAME_GAP_US) {
        capture->count = 0;
        capture->recording = 1;
        return;
    }
    if (!capture->recording) return;
    if (width > 65535UL) {
        capture->recording = 0;
        return;
    }
    count = capture->count;
    capture->pulses[count++] = (unsigned int)width;
    capture->count = count;

    /* Full and repeat leaders have different spaces. Seal at the end of
     * their stop mark. The foreground does the full timing checks. */
    if (count == CRISP_IR_NEC_PULSES ||
        (count == CRISP_IR_NEC_REPEAT_PULSES && capture->pulses[1] < NEC_REPEAT_SPACE_SPLIT_US)) {
        capture->end_us = now_us;
        capture->recording = 0;
        capture->ready = 1;
    }
}

int crisp_ir_nec_capture_read(struct crisp_ir_nec_capture *capture,
                             struct crisp_ir_nec_frame *frame)
{
    int result;
    if (!capture || !frame) return CRISP_IR_NEC_INVALID;
    if (!capture->ready) return CRISP_IR_NEC_NONE;
    result = crisp_ir_nec_receive(&capture->receiver, capture->pulses, capture->count,
                                 capture->end_us, frame);
    capture->ready = 0;
    return result;
}

const char *crisp_ir_elegoo_button(const struct crisp_ir_nec_frame *frame)
{
    if (!frame || frame->extended || frame->address != 0) return 0;
    switch (frame->command) {
    case 0x45: return "POWER";
    case 0x47: return "FUNC/STOP";
    case 0x46: return "VOL+";
    case 0x44: return "FAST BACK";
    case 0x40: return "PAUSE";
    case 0x43: return "FAST FORWARD";
    case 0x07: return "DOWN";
    case 0x15: return "VOL-";
    case 0x09: return "UP";
    case 0x19: return "EQ";
    case 0x0d: return "ST/REPT";
    case 0x16: return "0";
    case 0x0c: return "1";
    case 0x18: return "2";
    case 0x5e: return "3";
    case 0x08: return "4";
    case 0x1c: return "5";
    case 0x5a: return "6";
    case 0x42: return "7";
    case 0x52: return "8";
    case 0x4a: return "9";
    default: return 0;
    }
}
