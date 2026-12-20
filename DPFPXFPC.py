import polars as pl
n = pl.scan_parquet('/host_pq/dp/parquet/year=2026/month=12/day=19/DPTRBLGS.parquet').select(pl.len()).collect().item()
print(n)
