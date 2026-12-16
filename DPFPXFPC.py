# -*- coding: utf-8 -*-
"""
EIBDLNS2 - Branch Daily Outstanding Loan Summary Report (optimised v2)

Fixes vs v1:
  1. Restore SAS evaluation order: decode LOANTYPE first, mask, then
     decode the other 32 fields only on survivors (huge win).
  2. Fast one-pass pd_decode (nibble arithmetic, no (N,2L) int64 broadcast).
  3. Vectorised ebcdic_decode (bytes.translate + np.char.rstrip).
  4. Optional multi-process decode of ACCTFILE / NFEEFILE over byte ranges.
  5. Smaller default chunks + timing logs.
"""

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyreadstat
import saspy
from concurrent.futures import ProcessPoolExecutor
from datetime import timedelta
from pathlib import Path
import os
import time

OUTPUT_DIR = Path("/stgsrcsys/host/holding")
MIS_DIR    = Path("/stgsrcsys/host/uat/python/loans")

DATEFILE = Path("/host_pq/dwh/input/LOAN/DATEFILE")
FEEFILE  = "/host_pq/dwh/input/LOAN/NFEEFILE_{reptyear}{reptmon}{reptday}"
ACCTFILE = "/host_pq/dwh/input/LOAN/ACCTFILE_{reptyear}{reptmon}{reptday}"
BRANCHF  = Path("/sasdata/rawdata/lookup/LKP_BRANCH")

FEE_LRECL  = 300
ACCT_LRECL = 4000

# Tuned down from 500k: pd_decode temporaries dominate peak RSS.
FEE_CHUNK  = 200_000
ACCT_CHUNK = 100_000
N_WORKERS  = min(8, os.cpu_count() or 1)   # parallel decode workers
VERBOSE    = True

T0 = time.perf_counter()
def log(msg):
    if VERBOSE:
        print(f"[{time.perf_counter()-T0:7.1f}s] {msg}", flush=True)

# ---------------------------------------------------------------------------
# EBCDIC cp037 -> ASCII translation table (built once, picklable bytes)
# ---------------------------------------------------------------------------
_CP037 = bytes(range(256))
_ASCII = _CP037.decode("cp037", errors="replace").encode("ascii", errors="replace")
EBCDIC_TRANS = bytes.maketrans(_CP037, _ASCII)


# ---------------------------------------------------------------------------
# Fast packed-decimal decoder
#   pd_bytes: (N, L) uint8, sign nibble in low nibble of last byte
#   One pass, no (N, 2L) int64 broadcast.
# ---------------------------------------------------------------------------
def pd_decode(pd_bytes: np.ndarray, decimals: int = 0) -> np.ndarray:
    if pd_bytes.size == 0:
        return np.empty(0, dtype=np.float64)

    L = pd_bytes.shape[1]
    hi = (pd_bytes >> 4) & 0x0F
    lo = pd_bytes & 0x0F

    # last low nibble is the sign, not a digit
    lo_safe = lo.copy()
    lo_safe[:, -1] = 0

    # per-byte two-digit value, then scale by 10^(2*(L-1-i))
    vals = hi.astype(np.int64) * 10 + lo_safe.astype(np.int64)
    powers = (10 ** (2 * np.arange(L - 1, -1, -1, dtype=np.int64))).astype(np.int64)
    out = (vals * powers).sum(axis=1)

    sign = lo[:, -1]
    neg = (sign == 0x0D) | (sign == 0x0B)
    out = np.where(neg, -out, out)

    if decimals:
        out = out.astype(np.float64) / (10 ** decimals)
    else:
        out = out.astype(np.float64)
    return out


# ---------------------------------------------------------------------------
# Vectorised EBCDIC fixed-width field decoder
# ---------------------------------------------------------------------------
def ebcdic_decode(col: np.ndarray) -> np.ndarray:
    """col: (N, L) uint8 -> (N,) numpy unicode array, right-stripped."""
    if col.size == 0:
        return np.empty(0, dtype=f"U{col.shape[1]}")
    L = col.shape[1]
    raw = col.tobytes().translate(EBCDIC_TRANS)
    arr = np.frombuffer(raw, dtype=f"S{L}").astype(f"U{L}")
    return np.char.rstrip(arr)


# ---------------------------------------------------------------------------
# Chunk decoders (module-level so they are picklable for ProcessPoolExecutor)
# ---------------------------------------------------------------------------
def _decode_acct_chunk(raw: bytes):
    """Decode one chunk of ACCTFILE. Returns an Arrow table or None."""
    n = len(raw) // ACCT_LRECL
    if n == 0:
        return None
    arr = np.frombuffer(raw, dtype=np.uint8).reshape(n, ACCT_LRECL)

    # ---- STEP 1: decode ONLY loantype, build mask -----------------------
    loantype = pd_decode(arr[:, 84:86], 0).astype(np.int32)
    mask = (loantype == 135) | (loantype == 136)
    if not mask.any():
        return None

    # ---- STEP 2: decode remaining fields ONLY on survivors -------------
    a = arr[mask]
    lt = loantype[mask]

    tbl = pa.table({
        "acctno":   pa.array(pd_decode(a[:, 0:6],   0).astype(np.int64)),
        "name":     pa.array(ebcdic_decode(a[:, 6:30]),    type=pa.string()),
        "bankno":   pa.array(pd_decode(a[:, 62:64], 0).astype(np.int32)),
        "accbrch":  pa.array(pd_decode(a[:, 65:69], 0).astype(np.int32)),
        "noteno":   pa.array(pd_decode(a[:, 80:83], 0).astype(np.int64)),
        "reversed": pa.array(ebcdic_decode(a[:, 83:84]),   type=pa.string()),
        "loantype": pa.array(lt,                           type=pa.int32()),
        "ntbrch":   pa.array(pd_decode(a[:, 86:90], 0).astype(np.int32)),
        "pendbrh":  pa.array(pd_decode(a[:, 90:94], 0).astype(np.int32)),
        "lasttran": pa.array(pd_decode(a[:, 112:118], 0).astype(np.int64)),
        "curbal":   pa.array(pd_decode(a[:, 120:128], 2)),
        "intamt":   pa.array(pd_decode(a[:, 128:136], 2)),
        "paidind":  pa.array(ebcdic_decode(a[:, 260:261]), type=pa.string()),
        "ntint":    pa.array(ebcdic_decode(a[:, 295:296]), type=pa.string()),
        "intearn":  pa.array(pd_decode(a[:, 310:318], 2)),
        "accrual":  pa.array(pd_decode(a[:, 318:326], 7)),
        "intearn2": pa.array(pd_decode(a[:, 399:407], 2)),
        "intearn3": pa.array(pd_decode(a[:, 407:415], 2)),
        "intearn4": pa.array(pd_decode(a[:, 415:423], 2)),
        "feeamt":   pa.array(pd_decode(a[:, 456:464], 2)),
        "feeamt2":  pa.array(pd_decode(a[:, 464:472], 2)),
        "feeamt4":  pa.array(pd_decode(a[:, 553:561], 2)),
        "nfeeamt5": pa.array(pd_decode(a[:, 763:771], 2)),
        "nfeeamt6": pa.array(pd_decode(a[:, 771:779], 2)),
        "nfeeamt7": pa.array(pd_decode(a[:, 779:787], 2)),
        "feeamt8":  pa.array(pd_decode(a[:, 860:868], 2)),
        "feeamt9":  pa.array(pd_decode(a[:, 868:876], 2)),
        "feeamt13": pa.array(pd_decode(a[:, 884:892], 2)),
        "feeamt10": pa.array(pd_decode(a[:, 903:911], 2)),
        "feeamt11": pa.array(pd_decode(a[:, 911:919], 2)),
        "feeamt12": pa.array(pd_decode(a[:, 919:927], 2)),
        "feeamt14": pa.array(pd_decode(a[:, 927:935], 2)),
        "feeamt15": pa.array(pd_decode(a[:, 935:943], 2)),
        "feeamt16": pa.array(pd_decode(a[:, 943:951], 2)),
    })
    return tbl


def _decode_fee_chunk(raw: bytes):
    """Decode one chunk of NFEEFILE. Returns an Arrow table or None."""
    n = len(raw) // FEE_LRECL
    if n == 0:
        return None
    arr = np.frombuffer(raw, dtype=np.uint8).reshape(n, FEE_LRECL)

    # decode feepln first (cheap EBCDIC), mask, then amounts
    feepln = ebcdic_decode(arr[:, 21:23])
    mask = (feepln == "PA")
    if not mask.any():
        return None
    a = arr[mask]
    pln = feepln[mask]

    acctno = pd_decode(a[:, 0:6], 0).astype(np.int64)
    m2 = acctno < 3_000_000_000
    if not m2.any():
        return None
    a2 = a[m2]
    acctno = acctno[m2]
    pln = pln[m2]

    noteno   = pd_decode(a2[:, 6:9],  0).astype(np.int64)
    loantype = pd_decode(a2[:, 9:11], 0).astype(np.int32)
    m3 = (loantype == 135) | (loantype == 136)
    if not m3.any():
        return None
    a3 = a2[m3]

    tbl = pa.table({
        "acctno":   pa.array(acctno[m3], type=pa.int64()),
        "noteno":   pa.array(noteno[m3], type=pa.int64()),
        "loantype": pa.array(loantype[m3], type=pa.int32()),
        "feepln":   pa.array(pln[m3], type=pa.string()),
        "feeamta":  pa.array(pd_decode(a3[:, 34:42], 2)),
        "feeamtc":  pa.array(pd_decode(a3[:, 66:74], 2)),
        "feeamtb":  pa.array(pd_decode(a3[:, 74:82], 2)),
    })
    return tbl


def _iter_chunk_raw(fh, n_records_total, rec_len, chunk):
    """Yield (n_this, raw_bytes, processed) sequentially from an open file."""
    processed = 0
    while processed < n_records_total:
        n_this = min(chunk, n_records_total - processed)
        raw = fh.read(n_this * rec_len)
        if not raw:
            break
        n_this = len(raw) // rec_len
        processed += n_this
        yield n_this, raw, processed


def _decode_acctfile(acctfile_path, acct_parquet, chunk, n_workers):
    """Decode ACCTFILE in parallel chunks and write a single Parquet."""
    file_size = Path(acctfile_path).stat().st_size
    n_records_total = file_size // ACCT_LRECL
    log(f"  size {file_size:,} B -> ~{n_records_total:,} records")

    writer = None
    kept_total = 0
    batch = []

    def flush_batch(pool, batch):
        nonlocal writer, kept_total
        if not batch:
            return
        for tbl in pool.map(_decode_acct_chunk, batch):
            if tbl is None:
                continue
            kept_total += tbl.num_rows
            if writer is None:
                writer = pq.ParquetWriter(acct_parquet, tbl.schema,
                                          compression="zstd")
            writer.write_table(tbl)

    with open(acctfile_path, "rb") as fh, \
         ProcessPoolExecutor(max_workers=n_workers) as pool:
        for n_this, raw, processed in _iter_chunk_raw(
                fh, n_records_total, ACCT_LRECL, chunk):
            batch.append(raw)
            if len(batch) >= n_workers * 4:
                flush_batch(pool, batch)
                batch = []
                log(f"  ... {processed:,}/{n_records_total:,}  kept={kept_total:,}")
        flush_batch(pool, batch)

    if writer is not None:
        writer.close()
    return kept_total


# ===========================================================================
# STEP 1 - Report date
# ===========================================================================
with open(DATEFILE, "r") as f:
    first_line = f.readline()

EXTDATE_str = first_line[0:11].strip().zfill(11)
extdate_str = EXTDATE_str[:8]
EXTDATE     = int(EXTDATE_str)

con = duckdb.connect(":memory:")
REPTDATE = con.execute(
    f"SELECT CAST(strptime('{extdate_str}', '%m%d%Y') AS DATE)"
).fetchone()[0]

PREVDATE = REPTDATE - timedelta(days=1)
REPTDAY, PREVDAY = REPTDATE.day, PREVDATE.day
YY = REPTDATE.year - 1 if (REPTDATE.month == 1 and REPTDATE.day == 1) else REPTDATE.year

REPTYEAR     = str(REPTDATE.year)
PREVYEAR     = str(YY).zfill(4)
REPTMON      = str(REPTDATE.month).zfill(2)
REPTDAY_STR  = str(REPTDAY).zfill(2)
PREVDAY_STR  = str(PREVDAY).zfill(2)
RDATE        = REPTDATE.strftime("%d%m%Y")
REPTDATE_INT = int(REPTDATE.strftime("%y%m%d"))

print("REPORT ID : EIBDLNSA")
log(f"Report Date: {REPTDATE.strftime('%d/%m/%Y')}  Prev: {PREVDATE.strftime('%d/%m/%Y')}")
log(f"EXTDATE={EXTDATE} REPTDATE_INT={REPTDATE_INT}")

feefile_path  = FEEFILE.format(reptyear=REPTYEAR, reptmon=REPTMON, reptday=REPTDAY_STR)
acctfile_path = ACCTFILE.format(reptyear=REPTYEAR, reptmon=REPTMON, reptday=REPTDAY_STR)


# ===========================================================================
# STEP 2 - NFEEFILE -> Parquet
# ===========================================================================
fee_parquet = OUTPUT_DIR / f"NFEEFILE_{REPTYEAR}{REPTMON}{REPTDAY_STR}.parquet"

if fee_parquet.exists():
    log(f"NFEEFILE parquet cached: {fee_parquet}")
else:
    log(f"Decoding NFEEFILE: {feefile_path}")
    file_size = Path(feefile_path).stat().st_size
    n_records_total = file_size // FEE_LRECL
    log(f"  size {file_size:,} B -> ~{n_records_total:,} records")

    writer = None
    kept_total = 0
    with open(feefile_path, "rb") as fh:
        for n_this, raw, processed in _iter_chunk_raw(
                fh, n_records_total, FEE_LRECL, FEE_CHUNK):
            tbl = _decode_fee_chunk(raw)
            if tbl is None:
                continue
            kept_total += tbl.num_rows
            if writer is None:
                writer = pq.ParquetWriter(fee_parquet, tbl.schema,
                                          compression="zstd")
            writer.write_table(tbl)
            log(f"  ... {processed:,}/{n_records_total:,}  kept={kept_total:,}")

    if writer is not None:
        writer.close()
    log(f"  NFEEFILE parquet -> {fee_parquet}  ({kept_total:,} rows kept)")


# ===========================================================================
# STEP 3 - ACCTFILE -> Parquet  (parallel over chunks)
# ===========================================================================
acct_parquet = OUTPUT_DIR / f"ACCTFILE_{REPTYEAR}{REPTMON}{REPTDAY_STR}.parquet"

if acct_parquet.exists():
    log(f"ACCTFILE parquet cached: {acct_parquet}")
else:
    log(f"Decoding ACCTFILE: {acctfile_path}  workers={N_WORKERS}")
    kept = _decode_acctfile(acctfile_path, acct_parquet, ACCT_CHUNK, N_WORKERS)
    log(f"  ACCTFILE parquet -> {acct_parquet}  ({kept:,} rows kept)")


# ===========================================================================
# STEP 4 - LKP_BRANCH -> Parquet
# ===========================================================================
branch_parquet = OUTPUT_DIR / "LKP_BRANCH.parquet"
if branch_parquet.exists():
    log(f"LKP_BRANCH parquet cached: {branch_parquet}")
else:
    branch_rows = []
    with open(BRANCHF, "r", encoding="latin-1", newline="") as f:
        for line in f:
            line = line.rstrip("\r\n")
            if not line or line.startswith("NOTE:") or "The SAS System" in line:
                continue
            bank   = line[0:1]
            branch = line[1:4].strip()
            abbrev = line[5:8].rstrip()
            name   = line[11:41].rstrip()
            if not branch.isdigit():
                continue
            branch_rows.append({
                "bank": bank, "branch": int(branch),
                "abbrev": abbrev, "brchname": name,
            })
    df_branch = pd.DataFrame(branch_rows)
    pq.write_table(pa.Table.from_pandas(df_branch), branch_parquet)
    log(f"  {len(df_branch):,} branch rows -> {branch_parquet}")


# ===========================================================================
# STEP 5 - DuckDB processing
# ===========================================================================
log("DuckDB: building tables")

con.execute(f"""
    CREATE OR REPLACE TABLE feplan AS
    SELECT acctno, noteno, loantype, feepln, feeamta, feeamtc, feeamtb
    FROM read_parquet('{fee_parquet}')
""")

con.execute("""
    CREATE OR REPLACE TABLE feepo AS
    SELECT acctno, noteno,
           SUM(feeamta) AS feeamta,
           SUM(feeamtb) AS feeamtb,
           SUM(feeamtc) AS feeamtc
    FROM feplan
    GROUP BY acctno, noteno
""")

con.execute(f"""
    CREATE OR REPLACE TABLE loan_raw AS
    SELECT *,
        CASE
            WHEN COALESCE(pendbrh, 0) <> 0 THEN pendbrh
            WHEN COALESCE(ntbrch,  0) <> 0 THEN ntbrch
            ELSE accbrch
        END AS branch
    FROM read_parquet('{acct_parquet}')
    WHERE loantype IN (135, 136)
      AND (
            ( (reversed IS NULL OR reversed <> 'Y')
              AND noteno IS NOT NULL
              AND (paidind IS NULL OR paidind <> 'P') )
            OR
            ( paidind = 'P' AND lasttran = {REPTDATE_INT} )
          )
""")

con.execute("""
    CREATE OR REPLACE TABLE loan AS
    SELECT l.*,
        COALESCE(f.feeamta, 0) AS feeamta_f,
        COALESCE(f.feeamtb, 0) AS feeamtb_f,
        COALESCE(f.feeamtc, 0) AS feeamtc_f,
        -- NOTE: SAS original never reaches the 720/725 rule here because
        -- the LOAN step only contains 135/136 rows; kept for parity with v1.
        CASE
            WHEN l.acctno > 8000000000 AND l.loantype IN (720, 725)
            THEN l.feeamt + COALESCE(f.feeamta, 0) + COALESCE(f.feeamtc, 0)
            ELSE l.feeamt + COALESCE(f.feeamta, 0)
        END AS feeamt_final,
        CASE
            WHEN l.ntint = 'A'
            THEN l.curbal + l.intearn - l.intamt +
                 CASE
                     WHEN l.acctno > 8000000000 AND l.loantype IN (720, 725)
                     THEN l.feeamt + COALESCE(f.feeamta,0) + COALESCE(f.feeamtc,0)
                     ELSE l.feeamt + COALESCE(f.feeamta,0)
                 END
            ELSE l.curbal + l.accrual +
                 CASE
                     WHEN l.acctno > 8000000000 AND l.loantype IN (720, 725)
                     THEN l.feeamt + COALESCE(f.feeamta,0) + COALESCE(f.feeamtc,0)
                     ELSE l.feeamt + COALESCE(f.feeamta,0)
                 END
        END AS balance
    FROM loan_raw l
    LEFT JOIN feepo f
      ON l.acctno = f.acctno AND l.noteno = f.noteno
""")

con.execute(f"""
    CREATE OR REPLACE TABLE loan_summary AS
    SELECT branch,
           {EXTDATE} AS extdate,
           COUNT(*)  AS noacct,
           SUM(balance) AS brlnamt
    FROM loan
    GROUP BY branch, extdate
    ORDER BY branch
""")
log("DuckDB: loan_summary built")


# ===========================================================================
# STEP 6 - Cross-day MIS storage
# ===========================================================================
today_df  = con.execute("SELECT * FROM loan_summary").df()
today_sas = MIS_DIR / f"LOAN{REPTDAY_STR}.sas7bdat"
today_pq  = MIS_DIR / f"LOAN{REPTDAY_STR}.parquet"

sas = saspy.SASsession(cfgname="default")
sas.df2sd(today_df, table="MISLOAN_TODAY", libref="WORK")
sas.submit(f"""
    libname misout "{MIS_DIR}";
    data misout.LOAN{REPTDAY_STR};
        set WORK.MISLOAN_TODAY;
    run;
""")
log(f"MIS today SAS7BDAT saved: {today_sas}")

pq.write_table(pa.Table.from_pandas(today_df), today_pq, compression="zstd")
log(f"MIS today Parquet  saved: {today_pq}")

prev_sas = MIS_DIR / f"LOAN{PREVDAY_STR}.sas7bdat"
prev_pq  = MIS_DIR / f"LOAN{PREVDAY_STR}.parquet"

if prev_sas.exists():
    log(f"MIS prev SAS7BDAT found: {prev_sas}")
    df_prev, _ = pyreadstat.read_sas7bdat(str(prev_sas))
    df_prev.columns = [c.lower() for c in df_prev.columns]
    con.register("prevln_src", df_prev)
    con.execute("""
        CREATE OR REPLACE TABLE prevln AS
        SELECT branch, brlnamt AS pbrlnamt FROM prevln_src
    """)
elif prev_pq.exists():
    log(f"MIS prev Parquet  found: {prev_pq}")
    con.execute(f"""
        CREATE OR REPLACE TABLE prevln AS
        SELECT branch, brlnamt AS pbrlnamt
        FROM read_parquet('{prev_pq}')
    """)
else:
    log("MIS prev NOT FOUND -> using zeros")
    con.execute("""
        CREATE OR REPLACE TABLE prevln AS
        SELECT branch, CAST(0.0 AS DOUBLE) AS pbrlnamt
        FROM loan_summary WHERE 1=0
    """)

con.execute("""
    CREATE OR REPLACE TABLE loans AS
    SELECT COALESCE(l.branch, p.branch) AS branch,
           l.extdate, l.noacct, l.brlnamt,
           COALESCE(p.pbrlnamt, 0) AS pbrlnamt
    FROM loan_summary l
    FULL OUTER JOIN prevln p ON l.branch = p.branch
""")


# ===========================================================================
# STEP 7 - BRANCH + MLOAN
# ===========================================================================
con.execute(f"""
    CREATE OR REPLACE TABLE branch AS
    SELECT * FROM read_parquet('{branch_parquet}')
""")

con.execute("""
    CREATE OR REPLACE TABLE mloan AS
    SELECT COALESCE(l.branch, b.branch) AS branch,
           b.bank, b.abbrev, b.brchname,
           l.extdate,
           COALESCE(l.noacct, 0) AS noacct,
           l.pbrlnamt, l.brlnamt,
           l.brlnamt - l.pbrlnamt AS varianln
    FROM loans l
    LEFT JOIN branch b ON l.branch = b.branch
""")


# ===========================================================================
# STEP 8 - Final report
# ===========================================================================
report = con.execute("""
    SELECT branch AS code, abbrev, brchname AS name,
           noacct   AS no_of_accounts,
           pbrlnamt AS prev_amount,
           brlnamt  AS curr_amount,
           varianln AS variance
    FROM mloan
    WHERE branch IS NOT NULL
    UNION ALL
    SELECT 999999, 'TOTAL', 'TOTAL',
           SUM(noacct), SUM(pbrlnamt), SUM(brlnamt), SUM(varianln)
    FROM mloan
    ORDER BY code
""").arrow()


# ===========================================================================
# STEP 9 - Final output
# ===========================================================================
output_base = f"EIBDLNS2_Branch_Loan_Summary_{REPTDATE.strftime('%Y%m%d')}"

parquet_file = OUTPUT_DIR / f"{output_base}.parquet"
pq.write_table(report, parquet_file)
log(f"Final Parquet saved: {parquet_file}")

sas.df2sd(report.to_pandas(), table="EIBDLNS2", libref="WORK")
sas.submit(f"""
    libname out "{OUTPUT_DIR}";
    data out.{output_base};
        set WORK.EIBDLNS2;
    run;
""")
sas.endsas()
log(f"Final SAS7BDAT saved: {OUTPUT_DIR / (output_base + '.sas7bdat')}")


# ===========================================================================
# STEP 10 - Display
# ===========================================================================
print("\n" + "=" * 130)
print("PUBLIC BANK BERHAD")
print("BRANCH SUMMARY ON DAILY OUTSTANDING(RM)-BAE PERSONAL")
print(f"AS AT {RDATE}")
print("=" * 130)
print(f"{'BRANCH':<8} {'ABBREV':<8} {'NAME':<35} {'NO OF':>12} "
      f"{'PREV.AMOUNT':>20} {'CURR.AMOUNT':>20} {'VARIANCE':>20}")
print(f"{'CODE':<8} {'':<8} {'':<35} {'ACCOUNTS':>12} "
      f"{'(RM)':>20} {'(RM)':>20} {'(RM)':>20}")
print("-" * 130)

for row in report.to_pylist():
    code = row["code"]
    if code == 999999:
        print("-" * 130)
    print(f"{code:<8} {row['abbrev'] or '':<8} {row['name'] or '':<35} "
          f"{row['no_of_accounts']:>12,} "
          f"{row['prev_amount']:>20,.2f} "
          f"{row['curr_amount']:>20,.2f} "
          f"{row['variance']:>20,.2f}")

print("=" * 130)
con.close()
log("Processing complete!")
