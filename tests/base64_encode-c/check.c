/* SPDX-License-Identifier: MIT */
#include <crisp/base64_encode.h>
#include <stdio.h>
#include <string.h>

#define CHECK(expr) do { if (!(expr)) { fprintf(stderr, "Base64 encode failed at line %d\n", __LINE__); return 1; } } while (0)

int main(void)
{
    cl_u8 frame[] = {0, 255, 128, 102, 90, 90, 90, 90, 90};
    const cl_u8 saved[] = {0, 255, 128, 102, 90, 90, 90, 90, 90};
    cl_size written = 99;
    CHECK(cl_base64_encode(NULL, 0, NULL, 0, &written) == CL_OK && written == 0);
    CHECK(cl_base64_encode(NULL, 1, frame, 0, &written) == CL_INVALID_ARGUMENT && written == 0);
    CHECK(cl_base64_encode(frame, 1, NULL, 4, &written) == CL_INVALID_ARGUMENT && written == 0);
    CHECK(cl_base64_encode(frame, 1, NULL, 0, &written) == CL_INSUFFICIENT_CAPACITY && written == 0);
    CHECK(cl_base64_encode(frame, 4, frame, 8, NULL) == CL_INVALID_ARGUMENT);
    CHECK(cl_base64_encode(frame, 4, frame + 1, 7, &written) == CL_INSUFFICIENT_CAPACITY && written == 0);
    CHECK(cl_base64_encode(frame, 4, frame + 1, 8, &written) == CL_INVALID_ARGUMENT && written == 0);
    CHECK(memcmp(frame, saved, sizeof(frame)) == 0);
    CHECK(cl_base64_encode(frame, 4, frame, sizeof(frame), &written) == CL_OK && written == 8);
    CHECK(memcmp(frame, "AP+AZg==Z", sizeof(frame)) == 0);
    return 0;
}
