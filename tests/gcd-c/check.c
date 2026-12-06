/* SPDX-License-Identifier: MIT */
#include <limits.h>
#include <stdio.h>
#include <crisp/gcd.h>

int main(void)
{
    int a, b, expected;
    int fields;

    if (crisp_gcd(INT_MIN, 0) != -1 || crisp_gcd(1, INT_MIN) != -1)
        return 1;
#if INT_MAX > 32767
    if (crisp_gcd(32768, 1) != -1 || crisp_gcd(0, INT_MAX) != -1)
        return 1;
#endif
    while ((fields = scanf("%d%d%d", &a, &b, &expected)) == 3) {
        if (crisp_gcd(a, b) != expected) {
            fprintf(stderr, "gcd(%d, %d) differs from %d\n", a, b, expected);
            return 1;
        }
    }
    return fields != EOF || ferror(stdin);
}
