import polars as pl
import pyreadstat

# CRA
cra, _ = pyreadstat.read_sas7bdat("/sasdata/rawdata/deposit/DPCRATXT_20261223")
print("CRA rows:", len(cra))
print("CRA INV_STATUS:", cra["INV_STATUS"].value_counts())

# DEPO
depo_s, _ = pyreadstat.read_sas7bdat("/sas/deposit/dwh/integration/intg_dp_acct_saving.sas7bdat",
                                      columns=["ACCTNO", "CUSTCODE", "ENTITY_CD"])
depo_c, _ = pyreadstat.read_sas7bdat("/sas/deposit/dwh/integration/intg_dp_acct_current.sas7bdat",
                                      columns=["ACCTNO", "CUSTCODE", "ENTITY_CD"])
print("DEPO saving rows:", len(depo_s), "current rows:", len(depo_c))
print("DEPO ACCTNO dtype:", depo_s["ACCTNO"].dtype)
print("DEPO ACCTNO sample:", depo_s["ACCTNO"].head(5).tolist())
print("DEPO ENTITY_CD nulls:", depo_s["ENTITY_CD"].isna().sum())
print("DEPO ENTITY_CD values:", depo_s["ENTITY_CD"].value_counts().head(10))
