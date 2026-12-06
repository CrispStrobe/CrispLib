# SPDX-License-Identifier: MIT
from crisplib import date_valid, days_in_month, prng_next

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
for year, month, day, expected in date_vectors:
    assert date_valid(year, month, day) == expected, (year, month, day)
for args in [(2 ** 32 + 2000, 2, 29), (2000, 2 ** 32 + 2, 29), (2000, 2, 2 ** 32 + 29),
             (2000, 2, 29 - 2 ** 32), (2000, 2, 10 ** 50 + 29)]:
    assert date_valid(*args) == 0
for args in [(2000, 2, 1.5), (False, 2, 1), (2000, "2", 1), (2000, 2), (0, 0, None)]:
    try:
        date_valid(*args)
    except TypeError:
        continue
    raise AssertionError("noninteger date argument accepted")
last_day = days_in_month(1900, 2)
assert date_valid(1900, 2, last_day) == 1
assert date_valid(1900, 2, last_day + 1) == 0
print("calendar OK")
