from crisplib import lower_bound_i16
for values, key, position, found in vectors:
    actual = lower_bound_i16(tuple(values), key)
    assert type(actual[0]) is int and type(actual[1]) is bool
    assert actual == (position, bool(found))
assert lower_bound_i16(list(range(32767)), 32766) == (32766, True)
for values, key in (([True], 0), ([32768], 0), ([], -32769), ([1.5], 1), ([0] * 32768, 0)):
    try:
        lower_bound_i16(values, key)
    except (ValueError, TypeError):
        continue
    raise AssertionError("invalid input accepted")
print("search OK")
