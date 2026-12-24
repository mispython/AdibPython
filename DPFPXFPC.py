# inspect_flatfiles.py
# Run this on the server where the CFA/FNT files live:
#   python inspect_flatfiles.py
#
# It will print:
#   - file size
#   - detected record length (if size divides evenly by a plausible length)
#   - hex + ASCII dump of the first record (or first 1KB)
#   - EBCDIC (cp037) decode attempt
#   - auto-detected offsets of INV_STATUS values and date-like fields
#
# Paste the full output back.

from pathlib import Path
import os

FILES = {
    "CFA": "/sasdata/rawdata/deposit/DPCFATXT_261222",
    "FNT": "/sasdata/rawdata/deposit/DPCFARNT_261222",
}

# CRA record length for reference
CRA_RECORD_LENGTH = 942

# Known INV_STATUS values from the SAS code
VALID_STATUSES = ["ACT", "CEP", "CEU", "CCU", "CMU"]

# Plausible record lengths to try (add more if needed)
PLAUSIBLE_LENGTHS = [
    942, 900, 800, 600, 500, 400, 300, 250, 200, 150, 120, 100, 80, 60, 50,
]


def hex_ascii_dump(data: bytes, start: int = 0, length: int = 1024):
    end = min(len(data), start + length)
    chunk = data[start:end]
    lines = []
    for off in range(0, len(chunk), 16):
        row = chunk[off:off + 16]
        hexs = " ".join(f"{b:02X}" for b in row)
        asc = "".join(chr(b) if 32 <= b < 127 else "." for b in row)
        lines.append(f"{start + off:06d}  {hexs:<47}  {asc}")
    return "\n".join(lines)


def detect_record_length(size: int):
    """Return list of (rec_len, num_records) where size % rec_len == 0."""
    candidates = []
    for L in PLAUSIBLE_LENGTHS:
        if size % L == 0:
            candidates.append((L, size // L))
    # also try any divisor between 40 and 2000 if none matched
    if not candidates:
        for L in range(40, 2001):
            if size % L == 0 and size // L >= 1:
                candidates.append((L, size // L))
    return candidates


def find_markers(rec: bytes):
    """Try to locate INV_STATUS tags and date-like strings in a record."""
    findings = []

    # 1) INV_STATUS markers (ASCII or EBCDIC)
    for tag in VALID_STATUSES:
        # ASCII
        idx = rec.find(tag.encode("ascii"))
        if idx != -1:
            findings.append(f"  ASCII  {tag!r} at offset {idx}")
        # EBCDIC
        try:
            eb = tag.encode("cp037")
            idx = rec.find(eb)
            if idx != -1:
                findings.append(f"  EBCDIC {tag!r} at offset {idx}")
        except Exception:
            pass

    # 2) Date-like fields (dd/mm/yy, dd-mm-yy, yyyy-mm-dd) in EBCDIC or ASCII
    for enc in ("cp037", "ascii"):
        try:
            s = rec.decode(enc, errors="replace")
        except Exception:
            continue
        # scan for xx/xx/xx or xx-xx-xx patterns
        for i in range(len(s) - 8):
            seg = s[i:i + 10]
            if (seg.count("/") == 2 or seg.count("-") == 2):
                parts = seg.replace("-", "/").split("/")
                if len(parts) == 3 and all(p.strip().isdigit() and len(p.strip()) in (2, 4) for p in parts):
                    findings.append(f"  {enc} date-like at char {i}: {seg!r}")
                    break

    return findings


def inspect(path: str, label: str):
    print("=" * 80)
    print(f"{label}: {path}")
    print("=" * 80)

    p = Path(path)
    if not p.exists():
        # try .txt suffix
        alt = Path(str(p) + ".txt")
        if alt.exists():
            p = alt
            print(f"(using {p})")
        else:
            print(f"  ✗ File not found: {path}")
            print(f"  ✗ Also tried: {alt}")
            return

    raw = p.read_bytes()
    size = len(raw)
    print(f"  size = {size:,} bytes")

    # is it text?
    sample = raw[:2048]
    printable = sum(1 for b in sample if 32 <= b < 127 or b in (9, 10, 13))
    is_text = (len(sample) > 0 and printable / len(sample) > 0.85)
    print(f"  looks like text? {is_text}")

    # record length detection
    cands = detect_record_length(size)
    print(f"  plausible record lengths (len, num_records):")
    for L, N in cands[:10]:
        print(f"    {L:>6}  ->  {N:,} records")
    if not cands:
        print("    (none — size is prime or has no divisor in 40..2000)")

    # first bytes hex+ascii
    print(f"\n  --- first 1024 bytes (hex + ASCII) ---")
    print(hex_ascii_dump(raw, 0, 1024))

    # if text, show first lines
    if is_text:
        print(f"\n  --- first 5 lines (text) ---")
        try:
            text = raw.decode("utf-8", errors="replace")
        except Exception:
            text = raw.decode("latin-1", errors="replace")
        for i, line in enumerate(text.splitlines()[:5]):
            print(f"  {i+1}: {line!r}")

    # EBCDIC decode of first record
    if cands:
        rec_len = cands[0][0]
        rec = raw[:rec_len]
        print(f"\n  --- EBCDIC (cp037) decode of first {rec_len}-byte record ---")
        print(rec.decode("cp037", errors="replace"))

        print(f"\n  --- marker scan on first record ---")
        for f in find_markers(rec):
            print(f)
    else:
        # no clean record length; scan first 942 bytes anyway
        rec = raw[:CRA_RECORD_LENGTH]
        print(f"\n  --- marker scan on first 942 bytes ---")
        for f in find_markers(rec):
            print(f)

    # also do a marker scan on the second record if we have a record length
    if cands:
        rec_len = cands[0][0]
        if size >= rec_len * 2:
            rec2 = raw[rec_len:rec_len * 2]
            print(f"\n  --- marker scan on second record ---")
            for f in find_markers(rec2):
                print(f)

    print()


if __name__ == "__main__":
    for label, path in FILES.items():
        inspect(path, label)
