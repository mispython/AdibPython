cra_eq_path = f"/dwh/eq_d/cra{REPTYEAR}{REPTMON}{REPTDAY}.sas7bdat"
print("exists:", os.path.exists(cra_eq_path))
df, _ = pyreadstat.read_sas7bdat(cra_eq_path)
print(df.shape)
print(df.columns.tolist())
print(df[df["CUSTICKETNO"].astype(str).str.contains("FXRA", na=False)][["CUSTICKETNO","CUSTNAME","CURRENCY","CUSTFISS"]].head())
print(df[df["CUSTNAME"].astype(str).str.contains("ANZ", na=False)][["CUSTICKETNO","TICKETNO","CUSTNAME","CURRENCY","CUSTFISS","INT_PAY_FUND"]].head())
