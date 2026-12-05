/* SPDX-License-Identifier: MIT */
#include <crisp/hex.h>
#include <string.h>
#include <stdio.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "hex check at line %d\n", __LINE__); return 1; } } while (0)

int main(void)
{
    cl_u8 buffer[] = {48, 48, 70, 102, 56, 48, 0xaa};
    cl_u8 original[sizeof(buffer)];
    cl_size written = 42;

    memcpy(original, buffer, sizeof(buffer));
    CHECK(cl_hex_decode(NULL, 0, NULL, 0, &written) == CL_OK && written == 0);
    CHECK(cl_hex_decode(NULL, 2, buffer, 1, &written) == CL_INVALID_ARGUMENT && written == 0);
    CHECK(cl_hex_decode(buffer, 2, NULL, 1, &written) == CL_INVALID_ARGUMENT && written == 0);
    CHECK(cl_hex_decode(buffer, 2, NULL, 0, &written) == CL_INSUFFICIENT_CAPACITY && written == 0);
    CHECK(cl_hex_decode(buffer, 6, buffer, 3, NULL) == CL_INVALID_ARGUMENT);
    CHECK(cl_hex_decode(buffer, 6, buffer + 2, 3, &written) == CL_INVALID_ARGUMENT && written == 0);
    CHECK(cl_hex_decode(buffer + 1, 4, buffer, 2, &written) == CL_INVALID_ARGUMENT && written == 0);
    CHECK(memcmp(buffer, original, sizeof(buffer)) == 0);
    CHECK(cl_hex_decode(buffer, 6, buffer, 3, &written) == CL_OK && written == 3);
    CHECK(buffer[0] == 0 && buffer[1] == 255 && buffer[2] == 128);
    CHECK(memcmp(buffer + 3, original + 3, sizeof(buffer) - 3) == 0);
    CHECK(cl_hex_digit(-1) == -1 && cl_hex_digit(256) == -1);
    CHECK(cl_hex_pair(-32767, 48) == -1 && cl_hex_pair(48, 32767) == -1);
    return 0;
}
