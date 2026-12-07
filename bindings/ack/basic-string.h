/* SPDX-License-Identifier: MIT */
#ifndef CRISP_ACK_BASIC_STRING_H
#define CRISP_ACK_BASIC_STRING_H

/* ACK BASIC passes a string variable by reference. Its descriptor stores
 * the byte pointer, reference count, and length in that order. */
struct ack_basic_string {
    const char *text;
    int refs;
    int length;
};

#endif
