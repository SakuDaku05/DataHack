"""Builds the test files for the scenario tests from the three real files in data/raw/.

Usage:  python -I make_scenarios.py <raw_dir> <out_dir>

Each sub-folder of <out_dir> is one scenario; upload its files to the test folder of the bucket.
Nothing here touches the real landing folder.

  s1_replay/            the three real files (baseline)
  s1_replay_extra/      Day 1 again under a NEW file name (replay test)
  s2a_renamed/          Day 1 customers: column dob renamed to birth_date   -> must be caught
  s2b_removed/          Day 1 customers: column profession removed          -> must be caught
  s2c_reorder_extra/    Day 1 customers: two columns swapped + a new column -> must still give identical results
  s3_wait/              Day 0 + Day 1 where customer C00251 is missing (its three accounts arrive first)
  s3_wait_expiry/       + Day 2 and two more days that never contain C00251        -> expiry after 3 batch dates
  s3_wait_resolve/      + Day 2 that finally contains C00251                       -> resolved late parent
"""
import os
import sys

raw, out = sys.argv[1], sys.argv[2]
D0, D1, D2 = ("my_bank_16122026121212.csv", "my_bank_17122026121212.csv", "my_bank_18122026121212.csv")
LATE = "C00251"


def read(name):
    return open(os.path.join(raw, name), encoding="utf-8", newline="").read()


def write(scenario, name, text):
    folder = os.path.join(out, scenario)
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(folder, name), "w", encoding="utf-8", newline="") as f:
        f.write(text)


def edit_section(text, entity, fn):
    """Apply fn(header_cols, data_rows) -> (header_cols, data_rows) to one section and fix its trailer."""
    lines = text.split("\n")
    res, i = [], 0
    while i < len(lines):
        parts = lines[i].split("|")
        if parts[0] == "HEADER" and parts[1] == entity:
            header = parts[2:]
            j, rows = i + 1, []
            while lines[j].split("|")[0] == "DATA":
                rows.append(lines[j].split("|")[1:])
                j += 1
            header, rows = fn(header, rows)
            res.append("|".join(["HEADER", entity] + header))
            res += ["|".join(["DATA"] + r) for r in rows]
            res.append("|".join(["TRAILER", entity, str(len(rows))]))
            i = j + 1  # skip the old trailer
        else:
            res.append(lines[i])
            i += 1
    return "\n".join(res)


def rename_col(old, new):
    return lambda h, r: ([new if c == old else c for c in h], r)


def drop_col(col):
    def fn(h, r):
        k = h.index(col)
        return [c for c in h if c != col], [[v for n, v in enumerate(row) if n != k] for row in r]
    return fn


def swap_and_extend(a, b, extra):
    def fn(h, r):
        ia, ib = h.index(a), h.index(b)
        h2 = h[:]
        h2[ia], h2[ib] = h2[ib], h2[ia]
        r2 = []
        for row in r:
            row = row[:]
            row[ia], row[ib] = row[ib], row[ia]
            r2.append(row + ["x@example.test"])
        return h2 + [extra], r2
    return fn


def without_customer(cid):
    return lambda h, r: (h, [row for row in r if row[0] != cid])


d0, d1, d2 = read(D0), read(D1), read(D2)
late_row = next(r for r in [l.split("|")[1:] for l in d1.split("\n") if l.startswith("DATA|" + LATE + "|")])

# s1: replay
for n, t in ((D0, d0), (D1, d1), (D2, d2)):
    write("s1_replay", n, t)
write("s1_replay_extra", "my_bank_17122026121213.csv", d1)

# s2: schema changes (Day 1 customers only)
for scen, fn in (("s2a_renamed", rename_col("dob", "birth_date")), ("s2b_removed", drop_col("profession")), ("s2c_reorder_extra", swap_and_extend("cust_nm", "dob", "email"))):
    for n, t in ((D0, d0), (D1, edit_section(d1, "customers", fn)), (D2, d2)):
        write(scen, n, t)

# s3: child before parent
d1_wait = edit_section(d1, "customers", without_customer(LATE))
d2_resolve = edit_section(d2, "customers", lambda h, r: (h, r + [late_row]))
write("s3_wait", D0, d0)
write("s3_wait", D1, d1_wait)
for n, t in ((D0, d0), (D1, d1_wait), (D2, d2), ("my_bank_19122026121212.csv", d2), ("my_bank_20122026121212.csv", d2)):
    write("s3_wait_expiry", n, t)
for n, t in ((D0, d0), (D1, d1_wait), (D2, d2_resolve)):
    write("s3_wait_resolve", n, t)
print("scenarios written to", out)
