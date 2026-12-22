import pyreadstat
import os, glob

out_dir  = "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/20th"
temp_dir = "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/temp"

# What .sas7bdat files are in your output dirs?
for d in (out_dir, temp_dir):
    print(f"\n=== {d} ===")
    for f in sorted(glob.glob(os.path.join(d, "*.sas7bdat")))[-5:]:
        print(f"  {os.path.basename(f):35s} {os.path.getmtime(f)}")

# Read the latest DCID from out_dir and check CUSTNAME length
for fn in sorted(glob.glob(os.path.join(out_dir, "DCID*.sas7bdat")))[-3:]:
    df, meta = pyreadstat.read_sas7bdat(fn)
    print(f"\n{os.path.basename(fn)}")
    print(f"  CUSTNAME length = {meta.readstat_variable_types.get('CUSTNAME')} / "
          f"actual max chars = {df['CUSTNAME'].astype(str).str.len().max()}")
    print(f"  INVCURRAC type  = {meta.readstat_variable_types.get('INVCURRAC')}")
    print(f"  rows = {len(df)}")
    print(f"  sample CUSTNAME = {df['CUSTNAME'].head(3).tolist()}")
    print(f"  sample INVCURRAC= {df['INVCURRAC'].head(3).tolist()}")
