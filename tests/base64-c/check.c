/* SPDX-License-Identifier: MIT */
#include <crisp/base64.h>
#include <stdio.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "Base64 check failed at line %d\n", __LINE__); return 1; } } while (0)

int main(void)
{
    cl_u8 data[] = "AP+AZg==";
    const cl_u8 saved[] = "AP+AZg==";
    const cl_u8 bytes[] = {0, 255, 128, 102};
    cl_size written = 99;
    CHECK(cl_base64_decode(NULL, 0, NULL, 0, &written) == CL_OK && written == 0);
    CHECK(cl_base64_decode(NULL, 4, data, 4, &written) == CL_INVALID_ARGUMENT && written == 0);
    CHECK(cl_base64_decode(data, 4, NULL, 1, &written) == CL_INVALID_ARGUMENT && written == 0);
    CHECK(cl_base64_decode(data, 4, NULL, 0, &written) == CL_INSUFFICIENT_CAPACITY && written == 0);
    CHECK(cl_base64_decode(data, 8, data, 4, NULL) == CL_INVALID_ARGUMENT);
    CHECK(cl_base64_decode(data, 8, data, 3, &written) == CL_INSUFFICIENT_CAPACITY && written == 0);
    CHECK(memcmp(data, saved, sizeof(data)) == 0);
    CHECK(cl_base64_decode(data, 8, data, 4, &written) == CL_OK && written == 4);
    CHECK(memcmp(data, bytes, 4) == 0);
    CHECK(memcmp(data + 4, saved + 4, sizeof(data) - 4) == 0);
    return 0;
}
