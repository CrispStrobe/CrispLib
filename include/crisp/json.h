/* SPDX-License-Identifier: MIT */
#ifndef CRISP_JSON_H
#define CRISP_JSON_H

#include <crisp/types.h>

#define CL_JSON_MAX_BYTES 127
#define CL_JSON_MAX_TOKENS 12

#define CL_JSON_INVALID (-1)
#define CL_JSON_INCOMPLETE (-2)
#define CL_JSON_NO_SPACE (-3)
#define CL_JSON_RANGE (-4)

#define CL_JSON_OBJECT 1
#define CL_JSON_ARRAY 2
#define CL_JSON_STRING 3
#define CL_JSON_PRIMITIVE 4

/* Offsets are zero-based, end-exclusive; string spans exclude their quotes. */
typedef struct cl_json_token {
    cl_u8 kind;
    cl_u8 start;
    cl_u8 end;
    cl_u8 children;
} cl_json_token;

/* Both functions return the token count or a CL_JSON_* negative result.
 * A null input is valid for length zero. 'capacity' is in [0,12].
 * parse writes only on success; outputs may not overlap the input. */
int cl_json_tokens(const cl_u8 *data, cl_size length, int capacity);
int cl_json_parse(const cl_u8 *data, cl_size length, cl_json_token *output,
                  int capacity);

/* Inspect one token using the full 12-token capacity. */
#define CL_JSON_FIELD_KIND 0
#define CL_JSON_FIELD_START 1
#define CL_JSON_FIELD_END 2
#define CL_JSON_FIELD_CHILDREN 3

int cl_json_token_field(const cl_u8 *data, cl_size length, int index, int field);

#endif
