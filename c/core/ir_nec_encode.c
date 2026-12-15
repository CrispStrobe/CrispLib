/* SPDX-License-Identifier: MIT */
#include <limits.h>
#include "crisp/ir_nec.h"

#define LEADER_MARK_US 9000U
#define FRAME_SPACE_US 4500U
#define REPEAT_SPACE_US 2250U
#define BIT_MARK_US 560U
#define ONE_SPACE_US 1690U

int crisp_ir_nec_encode(const struct crisp_ir_nec_frame *frame,
                        unsigned int *pulses, unsigned int capacity)
{
    unsigned char octets[4];
    unsigned int bit, offset;
    if (!frame || !pulses || capacity < CRISP_IR_NEC_PULSES || frame->extended > 1)
        return CRISP_IR_NEC_INVALID;
#if UINT_MAX > 65535U
    if (frame->address > 65535U) return CRISP_IR_NEC_INVALID;
#endif
    if (!frame->extended && frame->address > 255U) return CRISP_IR_NEC_INVALID;
    octets[0] = (unsigned char)(frame->address & 255U);
    octets[1] = (unsigned char)(octets[0] ^ 255U);
    if (frame->extended) {
        const unsigned int high = frame->address >> 8;
        if (high == octets[1]) return CRISP_IR_NEC_INVALID;
        octets[1] = (unsigned char)high;
    }
    octets[2] = frame->command;
    octets[3] = (unsigned char)(octets[2] ^ 255U);
    pulses[0] = LEADER_MARK_US;
    pulses[1] = FRAME_SPACE_US;
    for (bit = 0; bit < 32; ++bit) {
        offset = 2 + bit * 2;
        pulses[offset] = BIT_MARK_US;
        pulses[offset + 1] = ((octets[bit / 8] >> (bit % 8)) & 1) ? ONE_SPACE_US : BIT_MARK_US;
    }
    pulses[CRISP_IR_NEC_PULSES - 1] = BIT_MARK_US;
    return CRISP_IR_NEC_PULSES;
}

int crisp_ir_nec_encode_repeat(unsigned int *pulses, unsigned int capacity)
{
    if (!pulses || capacity < CRISP_IR_NEC_REPEAT_PULSES) return CRISP_IR_NEC_INVALID;
    pulses[0] = LEADER_MARK_US;
    pulses[1] = REPEAT_SPACE_US;
    pulses[2] = BIT_MARK_US;
    return CRISP_IR_NEC_REPEAT_PULSES;
}
