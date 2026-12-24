import polars as pl
from pathlib import Path

def load_cra(path, rec_len):
    raw = Path(path).read_bytes()
    n = len(raw) // rec_len
    print(f"{path}: size={len(raw):,} rec_len={rec_len} -> {n} records, remainder={len(raw) % rec_len}")
    # decode BRANCH (0:3) and INV_STATUS (487:3) for first 5 records
    for i in range(min(5, n)):
        rec = raw[i*rec_len:(i+1)*rec_len]
        branch = rec[0:3].decode('cp037', errors='replace').strip()
        status = rec[487:490].decode('cp037', errors='replace').strip()
        print(f"  rec {i}: branch={branch!r} status={status!r}")

load_cra("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDCITX/DPCRATXT_20261223", 1017)
load_cra("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDCITX/DPCFATXT_20261223", 1015)
