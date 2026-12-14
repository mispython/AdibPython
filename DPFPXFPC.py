# -*- coding: utf-8 -*-
"""
EIBDFALE.py  -  flat file (direct read) -> DYIBU summaries -> SAS (permanent library)

Usage:
    python -u EIBDFALE.py                      # report date = yesterday
    python -u EIBDFALE.py --date 20261109      # explicit report date
    python -u EIBDFALE.py --workers 4          # override worker count
    python -u EIBDFALE.py --date 20261109 --limit 40
                                               # TEST: read only first 40 chunks (~6.8 GB),
                                               # print throughput + summaries, NOTHING is written

Requires: polars>=1.25, numpy, pandas, pyreadstat, saspy
"""
import os
import time
import argparse
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta, date
from pathlib import Path
from functools import partial

import numpy as np
import polars as pl
import pyreadstat
import saspy

# always flush so progress shows up even under nohup / pipes
print = partial(print, flush=True)

# =============================================================
# CONFIGURATION
# =============================================================
FLATFILE_PATTERN = "/stgsrcsys/host/holding/DPDARPGS_FB_{ymd}"   # <-- set to your real flat file name
INPUT_DYIBU_DIR  = "/stgsrcsys/host/uat/maa/python/input"        # existing dyibu*MM.sas7bdat (history)
OUTPUT_DIR       = "/stgsrcsys/host/uat/maa/python/output"       # <-- final .sas7bdat files go here
OUTPUT_LIBREF    = "MIS"                                          # SAS libref assigned to OUTPUT_DIR

# ---- flat file layout ----
LRECL          = 1693
OPENIND_EBCDIC = True        # True if the file was binary-transferred from the mainframe (text still EBCDIC)
CHUNK_RECORDS  = 100_000     # ~170 MB per chunk per worker


def _cpu_count() -> int:
    try:
        return len(os.sched_getaffinity(0))      # respects container / cgroup CPU limits
    except AttributeError:
        return os.cpu_count() or 4


WORKERS = min(_cpu_count(), 8)

SAS_EPOCH = date(1960, 1, 1)
D_04SEP04, D_15APR06 = 20040904, 20060415
D_16APR06, D_15SEP08 = 20060416, 20080915
D_16SEP08            = 20080916

KEYS     = ["BRANCH", "INTPLAN"]
OUT_COLS = ["BRANCH", "INTPLAN", "FDINO", "FDINO2", "FDI", "REPTDATE"]

# OPENIND bytes for 'D' and 'O'
if OPENIND_EBCDIC:
    OPEN_D, OPEN_O = 0xC4, 0xD6      # EBCDIC cp037
else:
    OPEN_D, OPEN_O = 0x44, 0x4F      # ASCII


# =============================================================
# PART 1: DIRECT FLAT FILE READ + FILTER (parallel, chunked)
# =============================================================
def _pd(b: np.ndarray) -> np.ndarray:
    """Packed-decimal decode. b = (n, length) uint8 slice. Returns int64 array."""
    n, length = b.shape
    val = np.zeros(n, dtype=np.int64)
    for j in range(length - 1):
        col = b[:, j].astype(np.int64)
        val = val * 100 + (col >> 4) * 10 + (col & 0x0F)
    last = b[:, length - 1].astype(np.int64)
    val = val * 10 + (last >> 4)
    sign = last & 0x0F
    return np.where((sign == 0x0D) | (sign == 0x0B), -val, val)


def _read_tbdate(path: str) -> date:
    """SAS REPTDATE step: @106 TBDATE PD6 in the first record, first 8 digits of Z11. = MMDDYYYY."""
    a = np.fromfile(path, dtype=np.uint8, count=LRECL).reshape(1, LRECL)
    z11 = f"{int(_pd(a[:, 105:111])[0]):011d}"
    return datetime.strptime(z11[:8], "%m%d%Y").date()


def _process_chunk(args):
    """
    Worker: read records [start, start+n) sequentially, then filter in stages so that
    only the few matching rows are ever decoded in full.
    Returns (records_read, dict_of_arrays_or_None).
    """
    path, start, n = args
    a = np.fromfile(path, dtype=np.uint8, count=n * LRECL,
                    offset=start * LRECL).reshape(n, LRECL)

    # Stage 1: header filter  (@3 BANKNO PD2, @24 REPTNO PD3, @27 FMTCODE PD2)
    idx = np.flatnonzero(_pd(a[:, 2:4]) == 33)
    if idx.size:
        idx = idx[_pd(a[idx, 23:26]) == 4001]
    if idx.size:
        fmt = _pd(a[idx, 26:28])
        idx = idx[(fmt == 1) | (fmt == 2)]
    if idx.size == 0:
        return n, None

    # Stage 2: OPENIND (@155 $1) and INTPLAN (@208 PD2)
    oi = a[idx, 154]
    idx = idx[(oi == OPEN_D) | (oi == OPEN_O)]
    if idx.size == 0:
        return n, None
    ip = _pd(a[idx, 207:209])
    keep = (((ip >= 340) & (ip <= 359)) |
            ((ip >= 448) & (ip <= 459)) |
            ((ip >= 461) & (ip <= 469)) |
            ((ip >= 580) & (ip <= 599)) |
            ((ip >= 660) & (ip <= 740)))
    idx, ip = idx[keep], ip[keep]
    if idx.size == 0:
        return n, None

    # Stage 3: decode remaining fields for survivors only
    branch = _pd(a[idx, 105:109])                    # @106 PD4
    acctno = _pd(a[idx, 109:115])                    # @110 PD6
    curbal = _pd(a[idx, 155:161]) / 100.0            # @156 PD6.2
    lmat   = _pd(a[idx, 391:397])                    # @392 PD6 (raw, Z11 = MMDDYYYY + 3 digits)

    # LMATDT as YYYYMMDD integer (0 when LMATDATE = 0)
    mmddyyyy = lmat // 1000
    mm, dd, yy = mmddyyyy // 1_000_000, (mmddyyyy // 10_000) % 100, mmddyyyy % 10_000
    lmatdt = np.where(lmat == 0, 0, yy * 10_000 + mm * 100 + dd)

    return n, {"BRANCH": branch, "ACCTNO": acctno, "CURBAL": curbal,
               "INTPLAN": ip, "LMATDT": lmatdt}


def build_fd(flatfile: str, reptdate: date, workers: int, limit=None) -> pl.DataFrame:
    if not Path(flatfile).is_file():
        raise SystemExit(f"ERROR: flat file not found: {flatfile}")

    tb = _read_tbdate(flatfile)
    if tb != reptdate:
        raise SystemExit(f"ERROR: TBDATE in flat file is {tb}, expected {reptdate}. "
                         f"Wrong file, or pass --date {tb:%Y%m%d}.")

    size = Path(flatfile).stat().st_size
    nrec = size // LRECL
    if size % LRECL:
        print(f"WARNING: file size is not a multiple of LRECL={LRECL}; "
              f"{size % LRECL} trailing bytes ignored (RDW/newline bytes in file?).")

    tasks = [(flatfile, s, min(CHUNK_RECORDS, nrec - s))
             for s in range(0, nrec, CHUNK_RECORDS)]
    if limit:
        tasks = tasks[:limit]
    print(f"Reading {flatfile}: {nrec:,} records total, {len(tasks)} chunks to process, "
          f"{workers} workers")

    t0 = time.time()
    parts, done_in, done_out = [], 0, 0
    with ProcessPoolExecutor(max_workers=workers) as ex:
        for k, (n_in, res) in enumerate(ex.map(_process_chunk, tasks, chunksize=1), 1):
            done_in += n_in
            if res is not None:
                parts.append(res)
                done_out += len(res["BRANCH"])
            if k % 10 == 0 or k == len(tasks):
                el = max(time.time() - t0, 1e-9)
                mbps = done_in * LRECL / 1e6 / el
                eta = (len(tasks) - k) * el / k
                print(f"  {k}/{len(tasks)} chunks | read {done_in:,} | kept {done_out:,} "
                      f"| {mbps:,.0f} MB/s | {el:,.0f}s elapsed | ETA {eta:,.0f}s")

    if not parts:
        raise SystemExit("ERROR: no rows matched. Check LRECL / layout / OPENIND_EBCDIC.")

    return pl.DataFrame({c: np.concatenate([p[c] for p in parts]) for c in parts[0]})


# =============================================================
# PART 2: SUMMARISE
# =============================================================
def summarise(fd, reptdate, lo=None, hi=None, exclude_zero=False):
    df = fd
    if exclude_zero:
        df = df.filter(pl.col("LMATDT") != 0)
    if lo is not None:
        df = df.filter(pl.col("LMATDT") >= lo)
    if hi is not None:
        df = df.filter(pl.col("LMATDT") <= hi)
    return (df.group_by(KEYS)
              .agg(pl.col("ACCTNO").n_unique().alias("FDINO"),
                   pl.len().alias("FDINO2"),
                   pl.col("CURBAL").sum().alias("FDI"))
              .with_columns(pl.lit(reptdate).cast(pl.Date).alias("REPTDATE"))
              .select(OUT_COLS).sort(KEYS))


def build_all(fd, reptdate):
    return {
        "DYIBUF": summarise(fd, reptdate),
        "DYIBUB": summarise(fd, reptdate, hi=D_04SEP04 - 1, exclude_zero=True),
        "DYIBUA": summarise(fd, reptdate, lo=D_04SEP04, hi=D_15APR06),
        "DYIBUN": summarise(fd, reptdate, lo=D_16APR06, hi=D_15SEP08),
        "DYIBUY": summarise(fd, reptdate, lo=D_16SEP08),
    }


# =============================================================
# PART 3: MONTHLY HISTORY MERGE + WRITE
# =============================================================
def normalise_existing(pdf) -> pl.DataFrame:
    pdf.columns = [c.upper() for c in pdf.columns]
    df = pl.from_pandas(pdf)
    dt = df.schema["REPTDATE"]
    if dt == pl.Date:
        pass
    elif isinstance(dt, pl.Datetime):
        df = df.with_columns(pl.col("REPTDATE").cast(pl.Date))
    elif dt.is_numeric():
        df = df.with_columns((pl.lit(SAS_EPOCH) +
                              pl.duration(days=pl.col("REPTDATE").cast(pl.Int64))).alias("REPTDATE"))
    else:
        df = df.with_columns(pl.col("REPTDATE").cast(pl.Utf8).str.to_date("%Y-%m-%d"))
    return df.select(pl.col("BRANCH").cast(pl.Int64), pl.col("INTPLAN").cast(pl.Int64),
                     pl.col("FDINO").cast(pl.UInt32), pl.col("FDINO2").cast(pl.UInt32),
                     pl.col("FDI").cast(pl.Float64), pl.col("REPTDATE"))


def load_existing(name, reptmon):
    path = Path(INPUT_DYIBU_DIR) / f"{name.lower()}{reptmon}.sas7bdat"
    if not path.exists():
        print(f"No existing {name}{reptmon} - will create new.")
        return None
    pdf, _ = pyreadstat.read_sas7bdat(str(path))
    df = normalise_existing(pdf)
    print(f"Loaded {name}{reptmon}: {len(df)} rows")
    return df


def combine(name, new_df, existing, reptday, reptdate):
    new_df = new_df.with_columns(pl.col("FDINO").cast(pl.UInt32), pl.col("FDINO2").cast(pl.UInt32))
    if reptday == "01" or existing is None:
        print(f"{name}: new month / no history - {len(new_df)} rows.")
        return new_df
    kept = existing.filter(pl.col("REPTDATE") != reptdate)
    print(f"{name}: {len(kept)} retained + {len(new_df)} new rows.")
    return pl.concat([kept, new_df], how="vertical_relaxed")


def save_via_saspy(sas, df, table):
    pdf = (df.with_columns((pl.col("REPTDATE") - pl.lit(SAS_EPOCH)).dt.total_days().alias("REPTDATE"))
             .to_pandas())
    sas.df2sd(pdf, table=table, libref=OUTPUT_LIBREF)
    sas.submit(f"proc datasets lib={OUTPUT_LIBREF} nolist; "
               f"modify {table}; format REPTDATE mmddyy10.; run; quit;")
    print(f"Wrote {table} -> {OUTPUT_DIR}/{table.lower()}.sas7bdat ({len(pdf)} rows)")


# =============================================================
# MAIN
# =============================================================
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", help="Report date YYYYMMDD (default: yesterday)")
    ap.add_argument("--workers", type=int, default=WORKERS, help="Parallel reader processes")
    ap.add_argument("--limit", type=int,
                    help="TEST MODE: only process first N chunks; prints summaries, writes nothing")
    args = ap.parse_args()

    reptdate = (datetime.strptime(args.date, "%Y%m%d").date() if args.date
                else (datetime.now() - timedelta(days=1)).date())
    ymd = reptdate.strftime("%Y%m%d")
    reptmon, reptday = reptdate.strftime("%m"), reptdate.strftime("%d")

    flatfile = FLATFILE_PATTERN.format(ymd=ymd)
    print(f"Report date: {reptdate}")
    T0 = time.time()

    # STEP A: read flat file directly and build FD
    fd = build_fd(flatfile, reptdate, args.workers, limit=args.limit)
    print(f"FD (filtered accounts): {len(fd):,} rows  [{time.time() - T0:,.0f}s]")

    # STEP B: summaries
    results = build_all(fd, reptdate)
    print(f"Summaries built  [{time.time() - T0:,.0f}s]")

    if args.limit:
        for name, df in results.items():
            print(f"{name}: {len(df)} rows")
        print("TEST MODE (--limit): nothing written. Remove --limit for the full run.")
        return

    # STEP C: merge with monthly history and write
    print("Starting SAS session ...")
    sas = saspy.SASsession()
    print(f"SAS session ready  [{time.time() - T0:,.0f}s]")
    Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)
    sas.saslib(OUTPUT_LIBREF, path=OUTPUT_DIR)
    try:
        for name, new_df in results.items():
            existing = None if reptday == "01" else load_existing(name, reptmon)
            save_via_saspy(sas, combine(name, new_df, existing, reptday, reptdate),
                           f"{name}{reptmon}")
    finally:
        sas.endsas()
    print(f"Done.  total {time.time() - T0:,.0f}s")


if __name__ == "__main__":
    main()
