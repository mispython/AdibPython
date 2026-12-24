# detect_record_len.py
from collections import Counter
from pathlib import Path

def detect_record_length(file_path):
    raw = Path(file_path).read_bytes()
    size = len(raw)
    print(f"\n{file_path}")
    print(f"  size = {size:,}")

    # BRANCH = 3 EBCDIC digits at offset 0 of each record.
    # CUSTICKETNO starts at offset 6 with 3 EBCDIC digits (e.g. '156' or 'TMR').
    # Actually CUSTICKETNO starts with a 3-char code that can be letters OR digits.
    # So use a looser pattern: 3 EBCDIC digits at offset 0, and 3 EBCDIC
    # alphanumerics at offset 6.
    def is_ebcdic_alnum(b):
        return (0xF0 <= b <= 0xF9) or (0xC1 <= b <= 0xC9) or (0xD1 <= b <= 0xD9) \
            or (0xE2 <= b <= 0xE9) or (0x81 <= b <= 0x89) or (0x91 <= b <= 0x99) \
            or (0xA2 <= b <= 0xA9) or 0x40 == b

    candidates = []
    for i in range(0, size - 10):
        b0, b1, b2 = raw[i], raw[i+1], raw[i+2]
        if not (0xF0 <= b0 <= 0xF9 and 0xF0 <= b1 <= 0xF9 and 0xF0 <= b2 <= 0xF9):
            continue
        # next 3 bytes after BRANCH (offset 3-5) and offset 6-8 should be alnum
        if all(is_ebcdic_alnum(raw[i+k]) for k in (3, 4, 5, 6, 7, 8)):
            candidates.append(i)

    print(f"  candidate record starts: {len(candidates)}")
    if len(candidates) > 1:
        diffs = Counter(candidates[i+1] - candidates[i] for i in range(len(candidates)-1))
        print(f"  most common gaps between candidates:")
        for gap, count in diffs.most_common(10):
            print(f"    {gap:>6}  ({count} times)")

    # Also try: treat every L in [800..1200] and count how many "records"
    # start with 3 EBCDIC digits at offset 0.
    print(f"  brute-force record length scan:")
    best = []
    for L in range(800, 1201):
        if L >= size:
            continue
        # count records (excluding last partial) that start with 3 EBCDIC digits
        n = size // L
        ok = 0
        for k in range(n):
            b0, b1, b2 = raw[k*L], raw[k*L+1], raw[k*L+2]
            if 0xF0 <= b0 <= 0xF9 and 0xF0 <= b1 <= 0xF9 and 0xF0 <= b2 <= 0xF9:
                ok += 1
        best.append((ok / n if n else 0, L, n))
    best.sort(reverse=True)
    print(f"  top record lengths by 'starts with 3 EBCDIC digits' ratio:")
    for ratio, L, n in best[:10]:
        print(f"    L={L:>5}  n_records={n:>5}  ratio={ratio:.3f}")

detect_record_length("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDCITX/DPCRATXT_20261223")
detect_record_length("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDCITX/DPCFATXT_20261223")
