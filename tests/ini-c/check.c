/* SPDX-License-Identifier: MIT */
#include <crisp/ini.h>
#include <stddef.h>
#include <stdio.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "INI check failed at line %d\n", __LINE__); return 1; \
} } while (0)

int main(void)
{
    unsigned char query[] = "ui\ncolor\n; settings\r\n[ui]\r\ncolor = blue ; note\r\ncolor=red";
    const unsigned char invalid[] = "\nx\nx = yes\nbad";
    const unsigned char empty[] = "\nx\nx=\n";
    unsigned char out[6] = { 201, 201, 201, 201, 201, 201 };
    int n = sizeof(query) - 1;

    CHECK(cl_ini_field(query, n, 4, -1) == 4);
    CHECK(cl_ini_field(query, n, 4, 0) == 'b');
    CHECK(cl_ini_field(query, n, 4, 3) == 'e');
    CHECK(cl_ini_field(query, n, 4, 4) == CL_INI_RANGE);
    CHECK(cl_ini_lookup(invalid, sizeof(invalid) - 1, out + 1, 4) == CL_INI_INVALID);
    CHECK(cl_ini_lookup(query, n, out + 1, 3) == CL_INI_NO_SPACE);
    CHECK(out[0] == 201 && out[1] == 201 && out[4] == 201 && out[5] == 201);
    CHECK(cl_ini_lookup(query, n, out + 1, 4) == 4);
    CHECK(out[0] == 201 && out[1] == 'b' && out[2] == 'l');
    CHECK(out[3] == 'u' && out[4] == 'e' && out[5] == 201);
    CHECK(cl_ini_lookup(empty, sizeof(empty) - 1, NULL, 0) == 0);
    CHECK(cl_ini_lookup(query, n, NULL, 0) == CL_INI_NO_SPACE);
    CHECK(cl_ini_lookup(query, n, NULL, 4) == CL_INI_RANGE);
    CHECK(cl_ini_field(NULL, 0, 4, -1) == CL_INI_INVALID);
    CHECK(cl_ini_field(NULL, 1, 4, -1) == CL_INI_RANGE);
    CHECK(cl_ini_field(NULL, -1, 4, -1) == CL_INI_RANGE);
    CHECK(cl_ini_field(query, n, 4, CL_INI_MAX_BYTES) == CL_INI_RANGE);
    CHECK(cl_ini_lookup(query, n, query, 4) == 4);
    CHECK(query[0] == 'b' && query[1] == 'l' && query[2] == 'u' && query[3] == 'e');
    puts("INI C OK");
    return 0;
}
