import pyreadstat, pandas as pd, datetime as dt

out_file  = "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/20th/dcid261221.sas7bdat"
# Also check the file you just found — the parent dir:
out_file  = "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/dcid261221.sas7bdat"
temp_file = "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/temp/dcid261221.sas7bdat"

print(f"today: {dt.date.today()}")
print(f"reptdate (days=2): {dt.date.today() - dt.timedelta(days=2)}")

for label, path in [("OUT", out_file), ("TEMP", temp_file)]:
    try:
        df, meta = pyreadstat.read_sas7bdat(path)
    except Exception as e:
        print(f"\n{label}: ❌ {e}")
        continue
    print(f"\n=== {label}: {path} ===")
    print(f"  rows = {len(df)}, cols = {len(df.columns)}")
    print(f"  CUSTNAME actual max chars = {df['CUSTNAME'].astype(str).str.len().max()}")
    print(f"  CUSTNAME variable type/len = {meta.readstat_variable_types.get('CUSTNAME')}"
          f" / {meta.original_variable_types.get('CUSTNAME')}")
    print(f"  INVCURRAC type = {meta.readstat_variable_types.get('INVCURRAC')}")
    print(f"  INVCURRAC sample = {df['INVCURRAC'].head(3).tolist()}")
    print(f"  ACCINT sample = {df['ACCINT'].head(3).tolist()}")
    print(f"  TRADEDT sample = {df['TRADEDT'].head(3).tolist()}")
    print(f"  column order = {list(df.columns)[:8]} ...")

# Also inspect metadata for the A1 files
print("\n=== A1 comparison files ===")
for label, path in [
    ("A1_UAT",  "/path/to/A1/dcid261221_uat.sas7bdat"),   # replace with actual A1 path
    ("A1_PROD", "/path/to/A1/dcid261221_prod.sas7bdat"),
]:
    try:
        df, meta = pyreadstat.read_sas7bdat(path)
    except Exception as e:
        print(f"\n{label}: ❌ {e}")
        continue
    print(f"\n{label}: rows={len(df)}  CUSTNAME maxlen={df['CUSTNAME'].astype(str).str.len().max()}")
