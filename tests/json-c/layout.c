/* SPDX-License-Identifier: MIT */
#include <crisp/json.h>
#include <stdio.h>
#define JSMN_HEADER
#include "../../vendor/jsmn/jsmn.h"

int main(void)
{
    printf("%d %d %d %d\n", (int)sizeof(cl_json_token), (int)sizeof(jsmn_parser),
           (int)sizeof(jsmntok_t), (int)(CL_JSON_MAX_TOKENS * sizeof(jsmntok_t)));
    return 0;
}
