/* SPDX-License-Identifier: MIT */
#include <crisp/json.h>
#include <stdio.h>

int main(void)
{
    int output = '0';
#ifdef WITH_JSON
    static const cl_u8 text[] = "[1]";
    int count = cl_json_tokens(text, 3, 2);
    if (count != 2 || cl_json_token_field(text, 3, 1, 1) != 1)
        return 1;
    output += count;
#endif
    putchar(output);
    putchar('\n');
    return 0;
}
