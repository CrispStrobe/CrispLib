# SPDX-License-Identifier: MIT
from crisplib import days_in_month, prng_next

for year, month, days in calendar_vectors:
    assert days_in_month(year, month) == days, (year, month)
for year, month in [(4294969296, 2), (2000, 4294967298), (-4294965296, 2),
                    (10 ** 50 + 2000, 2), (2000, 10 ** 50 + 2)]:
    assert days_in_month(year, month) == 0
for args in [(2000.5, 2), (True, 2), (2000, "2"), (2000, None), (2000,)]:
    try:
        days_in_month(*args)
    except TypeError:
        continue
    raise AssertionError("invalid arguments accepted")
assert prng_next(days_in_month(2000, 2)) == 4959
print("calendar OK")
