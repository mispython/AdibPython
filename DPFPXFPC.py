import pyreadstat, pandas as pd

uat, _  = pyreadstat.read_sas7bdat("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/A1/dcid261221_uat.sas7bdat")
prod, _ = pyreadstat.read_sas7bdat("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/A1/dcid261221_prod.sas7bdat")

u = uat.sort_values("TICKETNO").reset_index(drop=True)
p = prod.sort_values("TICKETNO").reset_index(drop=True)
m = u.merge(p, on="TICKETNO", suffixes=("_UAT", "_PROD"))

diff = m[(m["ACCINT_UAT"] - m["ACCINT_PROD"]).abs() > 1e-6][["TICKETNO", "ACCINT_UAT", "ACCINT_PROD"]]
print(f"ACCINT differing rows: {len(diff)}")
print(diff.head(20).to_string())
print(f"\nUAT ACCINT sum:  {diff['ACCINT_UAT'].sum():,.2f}")
print(f"PROD ACCINT sum: {diff['ACCINT_PROD'].sum():,.2f}")
print(f"ratio: {diff['ACCINT_PROD'].sum() / diff['ACCINT_UAT'].sum():.4f}")
