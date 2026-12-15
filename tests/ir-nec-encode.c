/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include "crisp/ir_nec.h"

static void check_frame(const struct crisp_ir_nec_frame *frame, const unsigned char expected[4])
{
    unsigned int pulses[CRISP_IR_NEC_PULSES];
    struct crisp_ir_nec_frame decoded;
    unsigned int bit;
    assert(crisp_ir_nec_encode(frame, pulses, CRISP_IR_NEC_PULSES) == CRISP_IR_NEC_PULSES);
    assert(pulses[0] == 9000 && pulses[1] == 4500 && pulses[66] == 560);
    for (bit = 0; bit < 32; ++bit) {
        assert(pulses[2 + 2 * bit] == 560);
        assert(pulses[3 + 2 * bit] == ((expected[bit / 8] >> (bit % 8)) & 1 ? 1690 : 560));
    }
    assert(crisp_ir_nec_decode(pulses, CRISP_IR_NEC_PULSES, &decoded) == CRISP_IR_NEC_FRAME);
    assert(decoded.address == frame->address && decoded.command == frame->command);
    assert(decoded.extended == frame->extended);
}

int main(void)
{
    const struct crisp_ir_nec_frame standard = {0, 0x45, 0};
    const struct crisp_ir_nec_frame extended = {0x1234, 0xa5, 1};
    const struct crisp_ir_nec_frame ambiguous = {0xff00, 0x45, 1};
    const struct crisp_ir_nec_frame bad_address = {256, 0, 0};
    const struct crisp_ir_nec_frame bad_variant = {0, 0, 2};
    const unsigned char expected_standard[] = {0x00, 0xff, 0x45, 0xba};
    const unsigned char expected_extended[] = {0x34, 0x12, 0xa5, 0x5a};
    unsigned int pulses[CRISP_IR_NEC_PULSES];
    unsigned int i;

    check_frame(&standard, expected_standard);
    check_frame(&extended, expected_extended);
    for (i = 0; i < CRISP_IR_NEC_PULSES; ++i) pulses[i] = 123;
    assert(crisp_ir_nec_encode(&standard, pulses, CRISP_IR_NEC_PULSES - 1) == CRISP_IR_NEC_INVALID);
    assert(crisp_ir_nec_encode(&ambiguous, pulses, CRISP_IR_NEC_PULSES) == CRISP_IR_NEC_INVALID);
    assert(crisp_ir_nec_encode(&bad_address, pulses, CRISP_IR_NEC_PULSES) == CRISP_IR_NEC_INVALID);
    assert(crisp_ir_nec_encode(&bad_variant, pulses, CRISP_IR_NEC_PULSES) == CRISP_IR_NEC_INVALID);
    assert(crisp_ir_nec_encode_repeat(pulses, 2) == CRISP_IR_NEC_INVALID);
    for (i = 0; i < CRISP_IR_NEC_PULSES; ++i) assert(pulses[i] == 123);
    assert(crisp_ir_nec_encode_repeat(pulses, 3) == 3);
    assert(pulses[0] == 9000 && pulses[1] == 2250 && pulses[2] == 560 && pulses[3] == 123);
    return 0;
}
