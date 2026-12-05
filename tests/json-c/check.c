/* SPDX-License-Identifier: MIT */
#include <crisp/json.h>
#include <string.h>

int main(void)
{
    static const cl_u8 input[] = "{\"key\":[true,1]}";
    cl_json_token out[6], original[6];
    int n;
    memset(out, 77, sizeof(out));
    memcpy(original, out, sizeof(out));
    if (cl_json_parse(input, sizeof(input)-1, out, 4) != CL_JSON_NO_SPACE ||
        memcmp(out, original, sizeof(out)) != 0)
        return 1;
    if (cl_json_parse(input, sizeof(input)-1, out, 5) != 5 ||
        out[0].kind != CL_JSON_OBJECT || out[0].children != 1 ||
        out[1].kind != CL_JSON_STRING || out[1].children != 1 ||
        out[2].kind != CL_JSON_ARRAY || out[2].children != 2 ||
        out[3].kind != CL_JSON_PRIMITIVE || out[3].children != 0 ||
        out[4].start != 13 || out[4].end != 14 || out[5].kind != 77)
        return 2;
    for (n = 0; n < 5; ++n)
        if (out[n].start > out[n].end || out[n].end > sizeof(input)-1)
            return 3;
    if (cl_json_parse(NULL, 0, NULL, 0) != 0 ||
        cl_json_parse(NULL, 0, NULL, 1) != CL_JSON_RANGE ||
        cl_json_tokens(NULL, 1, 0) != CL_JSON_RANGE)
        return 4;
    if (cl_json_token_field(input, sizeof(input)-1, 1, CL_JSON_FIELD_START) != 2 ||
        cl_json_token_field(input, sizeof(input)-1, 1, 4) != CL_JSON_RANGE ||
        cl_json_token_field(input, sizeof(input)-1, -1, 0) != CL_JSON_RANGE ||
        cl_json_token_field((const cl_u8 *)"[}", 2, 0, 0) != CL_JSON_INVALID ||
        cl_json_token_field((const cl_u8 *)"[", 1, 0, 0) != CL_JSON_INCOMPLETE)
        return 5;
    return 0;
}
