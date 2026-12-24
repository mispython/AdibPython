# inspect_flatfiles.py
# Run: python inspect_flatfiles.py
# Paste the full output back.

from pathlib import Path

FILES = {
    "CRA": {
        "path": "/sasdata/rawdata/deposit/DPCRATXT_20261223",
        "record_length": 942,    # from your existing CRA_LAYOUT
    },
    "CFA": {
        "path": "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDCITX/DPCFATXT_20261223",
        "record_length": 1024,   # detected: record 2 starts at 0x0400
    },
    "FNT": {
        "path": "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDCITX/DPCFARNT_20261223",
        "record_length": 956,    # detected: 1912 / 2 = 956
    },
}


def hex_ascii_dump(data: bytes, start: int = 0, length: int = 2048):
    end = min(len(data), start + length)
    chunk = data[start:end]
    lines = []
    for off in range(0, len(chunk), 16):
        row = chunk[off:off + 16]
        hexs = " ".join(f"{b:02X}" for b in row)
        asc = "".join(chr(b) if 32 <= b < 127 else "." for b in row)
        lines.append(f"{start + off:06d}  {hexs:<47}  {asc}")
    return "\n".join(lines)


def ebcdic_with_offsets(rec: bytes):
    s = rec.decode("cp037", errors="replace")
    lines = []
    for i in range(0, len(s), 32):
        seg = s[i:i + 32]
        vis = "".join(c if 32 <= ord(c) < 127 else "." for c in seg)
        lines.append(f"{i:04d}  {vis}")
    return "\n".join(lines)


def find_runs_of_spaces(rec: bytes, min_run: int = 2):
    runs = []
    i = 0
    while i < len(rec):
        if rec[i] == 0x40:
            j = i
            while j < len(rec) and rec[j] == 0x40:
                j += 1
            if j - i >= min_run:
                runs.append((i, j - 1, j - i))
            i = j
        else:
            i += 1
    return runs


def find_packed_decimal_runs(rec: bytes, min_len: int = 3):
    runs = []
    i = 0
    while i < len(rec):
        j = i
        ok = True
        while j < len(rec):
            b = rec[j]
            hi = (b >> 4) & 0x0F
            lo = b & 0x0F
            if hi > 9 or (lo > 9 and lo not in (0x0C, 0x0D, 0x0F)):
                ok = False
                break
            if lo in (0x0C, 0x0D, 0x0F):
                j += 1
                break
            j += 1
        if ok and j - i >= min_len:
            runs.append((i, j - 1, j - i))
            i = j
        else:
            i += 1
    return runs


def find_ebcdic_dates(rec: bytes):
    """Find EBCDIC date-like substrings (yyyy-mm-dd or dd/mm/yy)."""
    s = rec.decode("cp037", errors="replace")
    hits = []
    for i in range(len(s) - 8):
        seg = s[i:i + 10]
        if seg.count("-") == 2 or seg.count("/") == 2:
            sep = "-" if "-" in seg else "/"
            parts = seg.split(sep)
            if (len(parts) == 3
                    and all(p.strip().isdigit() and len(p.strip()) in (2, 4) for p in parts)):
                hits.append((i, seg))
    return hits


def inspect(label: str, cfg: dict):
    print("=" * 80)
    print(f"{label}: {cfg['path']}")
    print("=" * 80)

    p = Path(cfg["path"])
    if not p.exists():
        alt = Path(str(p) + ".txt")
        if alt.exists():
            p = alt
        else:
            print(f"  ✗ File not found: {cfg['path']}")
            return

    raw = p.read_bytes()
    size = len(raw)
    rec_len = cfg["record_length"]
    n_records = size // rec_len
    remainder = size % rec_len
    print(f"  size = {size:,} bytes")
    print(f"  record_length = {rec_len}")
    print(f"  num_records (floor) = {n_records}")
    print(f"  remainder = {remainder} bytes")
    print()

    # --- first full record hex dump ---
    print(f"  --- FIRST RECORD ({rec_len} bytes): hex + ASCII ---")
    print(hex_ascii_dump(raw, 0, rec_len))
    print()

    # --- EBCDIC decode with char offsets ---
    rec0 = raw[:rec_len]
    print(f"  --- FIRST RECORD: EBCDIC (cp037) decode with char offsets ---")
    print(ebcdic_with_offsets(rec0))
    print()

    # --- space runs ---
    print(f"  --- space runs (0x40) in first record ---")
    for start, end, length in find_runs_of_spaces(rec0, min_run=2):
        print(f"    offset {start:4d}..{end:4d}  len={length}")
    print()

    # --- packed decimal runs ---
    print(f"  --- packed-decimal-like runs in first record ---")
    for start, end, length in find_packed_decimal_runs(rec0, min_len=3):
        chunk = rec0[start:end + 1]
        digits = []
        for b in chunk[:-1]:
            digits.append((b >> 4) & 0x0F)
            digits.append(b & 0x0F)
        last = chunk[-1]
        digits.append((last >> 4) & 0x0F)
        sign = last & 0x0F
        digit_str = "".join(str(d) for d in digits)
        print(f"    offset {start:4d}..{end:4d}  len={length}  digits={digit_str}  sign=0x{sign:X}")
    print()

    # --- EBCDIC date-like fields ---
    print(f"  --- EBCDIC date-like fields in first record ---")
    for off, seg in find_ebcdic_dates(rec0):
        print(f"    offset {off:4d}: {seg!r}")
    print()

    # --- second record EBCDIC decode (if exists) ---
    if size >= rec_len * 2:
        rec1 = raw[rec_len:rec_len * 2]
        print(f"  --- SECOND RECORD: EBCDIC decode with char offsets ---")
        print(ebcdic_with_offsets(rec1))
        print()

    # --- trailer (if remainder) ---
    if remainder > 0:
        print(f"  --- TRAILER ({remainder} bytes) hex + ASCII ---")
        print(hex_ascii_dump(raw, size - remainder, remainder))
        print()

    print()


if __name__ == "__main__":
    for label, cfg in FILES.items():
        inspect(label, cfg)
