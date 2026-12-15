/* SPDX-License-Identifier: MIT */
#ifndef CRISP_IR_NEC_H
#define CRISP_IR_NEC_H

#define CRISP_IR_NEC_PULSES 67
#define CRISP_IR_NEC_REPEAT_PULSES 3

/* One demodulated NEC frame starts with the carrier mark. An active-low
 * receiver measures marks at low level and spaces at high level. */
struct crisp_ir_nec_frame {
    unsigned int address;
    unsigned char command;
    unsigned char extended;
};

/* Start zero-initialized. A repeat is associated with the most recent
 * valid frame and expires when the stream goes idle. */
struct crisp_ir_nec_receiver {
    struct crisp_ir_nec_frame last;
    unsigned long last_end_us;
    unsigned char has_last;
};

/* Single-slot, active-low capture for a GPIO change interrupt. Initialize
 * while the interrupt is detached. Only the interrupt calls edge; only the
 * foreground calls read. Input timestamps come from the same clock. */
struct crisp_ir_nec_capture {
    struct crisp_ir_nec_receiver receiver;
    unsigned long last_edge_us;
    unsigned char high;
    unsigned char recording;
    volatile unsigned char ready;
    volatile unsigned int count;
    volatile unsigned long end_us;
    volatile unsigned int pulses[CRISP_IR_NEC_PULSES];
};

enum crisp_ir_nec_result {
    CRISP_IR_NEC_INVALID = -1,
    CRISP_IR_NEC_NONE = 0,
    CRISP_IR_NEC_FRAME = 1,
    CRISP_IR_NEC_REPEAT = 2
};

/* Write nominal mark/space lengths to a caller-owned buffer. Return the
 * number of elements written, or CRISP_IR_NEC_INVALID without writing.
 * A standard address is 0..255. An extended address is 0..65535
 * with a high byte that differs from the inverse of its low byte. */
int crisp_ir_nec_encode(const struct crisp_ir_nec_frame *frame,
                        unsigned int *pulses, unsigned int capacity);
int crisp_ir_nec_encode_repeat(unsigned int *pulses, unsigned int capacity);

/* Pulse lengths are microseconds, alternating mark and space from the
 * leader mark through the stop mark. Exclude both surrounding idle gaps.
 * The decoder only reads an exact frame or repeat length. It updates frame
 * only for a complete command. */
int crisp_ir_nec_decode(const volatile unsigned int *pulses, unsigned int count,
                        struct crisp_ir_nec_frame *frame);

/* As above, but supply the microsecond timer value at the end of the stop
 * mark. Unsigned subtraction tolerates one timer wrap. Return NONE for a
 * repeat lacking a recent command. Set frame for FRAME and valid REPEAT. */
int crisp_ir_nec_receive(struct crisp_ir_nec_receiver *receiver,
                         const volatile unsigned int *pulses, unsigned int count,
                         unsigned long end_us, struct crisp_ir_nec_frame *frame);

/* Capture one event without blocking. The edge function only measures and
 * stores timings; checksum and repeat processing run inside read. A full
 * unread slot remains available until read, even if more edges arrive. */
void crisp_ir_nec_capture_begin(struct crisp_ir_nec_capture *capture, int high,
                               unsigned long now_us);
void crisp_ir_nec_capture_edge(struct crisp_ir_nec_capture *capture, int high,
                              unsigned long now_us);
int crisp_ir_nec_capture_read(struct crisp_ir_nec_capture *capture,
                             struct crisp_ir_nec_frame *frame);

/* Return the button label from ELEGOO lesson 2.13, or a null pointer if
 * the address, protocol variant, or command is absent from that table. */
const char *crisp_ir_elegoo_button(const struct crisp_ir_nec_frame *frame);

#endif
