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

static int cl_json_read(const cl_u8 *data, cl_size length, jsmntok_t *tokens,
                        int capacity)
{
    jsmn_parser parser;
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

    return result;
}

static int cl_json_kind(jsmntype_t kind)
{
    switch (kind) {
    case JSMN_OBJECT: return CL_JSON_OBJECT;
    case JSMN_ARRAY: return CL_JSON_ARRAY;
    case JSMN_STRING: return CL_JSON_STRING;
    default: return CL_JSON_PRIMITIVE;
    }
}

int cl_json_tokens(const cl_u8 *data, cl_size length, int capacity)
{
    jsmntok_t tokens[CL_JSON_MAX_TOKENS];
    return cl_json_read(data, length, tokens, capacity);
}

int cl_json_parse(const cl_u8 *data, cl_size length, cl_json_token *output,
                  int capacity)
{
    jsmntok_t tokens[CL_JSON_MAX_TOKENS];
    int count, i;
    if (capacity > 0 && output == NULL)
        return CL_JSON_RANGE;
    count = cl_json_read(data, length, tokens, capacity);
    for (i = 0; i < count; ++i) {
        output[i].kind = (cl_u8)cl_json_kind(tokens[i].type);
        output[i].start = (cl_u8)tokens[i].start;
        output[i].end = (cl_u8)tokens[i].end;
        output[i].children = (cl_u8)tokens[i].size;
    }
    return count;
}

int cl_json_token_field(const cl_u8 *data, cl_size length, int index, int field)
{
    jsmntok_t tokens[CL_JSON_MAX_TOKENS];
    int count;
    if (index < 0 || index >= CL_JSON_MAX_TOKENS ||
        field < CL_JSON_FIELD_KIND || field > CL_JSON_FIELD_CHILDREN)
        return CL_JSON_RANGE;
    count = cl_json_read(data, length, tokens, CL_JSON_MAX_TOKENS);
    if (count < 0)
        return count;
    if (index >= count)
        return CL_JSON_RANGE;
    switch (field) {
    case CL_JSON_FIELD_KIND: return cl_json_kind(tokens[index].type);
    case CL_JSON_FIELD_START: return tokens[index].start;
    case CL_JSON_FIELD_END: return tokens[index].end;
    default: return tokens[index].size;
    }
}
