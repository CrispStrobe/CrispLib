/* SPDX-License-Identifier: MIT */
#include <crisp/json.h>

/* This translation unit owns the upstream implementation and its configuration. */
#ifdef JSMN_PARENT_LINKS
#error CrispLib JSON requires the qualified parentless token layout
#endif
#ifdef JSMN_HEADER
#error CrispLib JSON requires the jsmn implementation
#endif
#define JSMN_STATIC
#define JSMN_STRICT
#include "../../vendor/jsmn/jsmn.h"

static int cl_json_run(const cl_u8 *data, cl_size length, cl_json_token *output,
                       int capacity)
{
    jsmn_parser parser;
    jsmntok_t tokens[CL_JSON_MAX_TOKENS];
    cl_size i;
    int result;

    if (length > CL_JSON_MAX_BYTES || capacity < 0 ||
        capacity > CL_JSON_MAX_TOKENS || (length != 0 && data == NULL))
        return CL_JSON_RANGE;
    for (i = 0; i < length; ++i) {
        unsigned int c = data[i];
        if (c != 9 && c != 10 && c != 13 && (c < 32 || c > 126))
            return CL_JSON_INVALID;
    }

    jsmn_init(&parser);
    result = jsmn_parse(&parser, (const char *)data, length, tokens,
                        (unsigned int)capacity);
    if (result == JSMN_ERROR_NOMEM)
        return CL_JSON_NO_SPACE;
    if (result == JSMN_ERROR_PART)
        return CL_JSON_INCOMPLETE;
    if (result < 0)
        return CL_JSON_INVALID;

    if (output != NULL) {
        for (i = 0; i < (cl_size)result; ++i) {
            switch (tokens[i].type) {
            case JSMN_OBJECT: output[i].kind = CL_JSON_OBJECT; break;
            case JSMN_ARRAY: output[i].kind = CL_JSON_ARRAY; break;
            case JSMN_STRING: output[i].kind = CL_JSON_STRING; break;
            default: output[i].kind = CL_JSON_PRIMITIVE; break;
            }
            output[i].start = (cl_u8)tokens[i].start;
            output[i].end = (cl_u8)tokens[i].end;
            output[i].children = (cl_u8)tokens[i].size;
        }
    }
    return result;
}

int cl_json_tokens(const cl_u8 *data, cl_size length, int capacity)
{
    return cl_json_run(data, length, NULL, capacity);
}

int cl_json_parse(const cl_u8 *data, cl_size length, cl_json_token *output,
                  int capacity)
{
    if (capacity > 0 && output == NULL)
        return CL_JSON_RANGE;
    return cl_json_run(data, length, output, capacity);
}
