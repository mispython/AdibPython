def process_cis_equity(rep_date):
    """Process CIS equity data from the hive-partitioned parquet
    year=YYYY/month=MM/day=DD/CIS_CUST_DAILY.parquet"""
    records = []

    try:
        y = rep_date['year']
        m = rep_date['month']
        d = rep_date['day_of_month']

        # Try zero-padded month/day first (month=03), then unpadded (month=3)
        candidates = [
            f"{CIS_PARQUET_ROOT}year={y}/month={m:02d}/day={d:02d}/CIS_CUST_DAILY.parquet",
            f"{CIS_PARQUET_ROOT}year={y}/month={m}/day={d}/CIS_CUST_DAILY.parquet",
        ]
        cis_file = next((c for c in candidates if os.path.exists(c)), None)

        if cis_file is None:
            print(f"  No CIS parquet found for {y}-{m:02d}-{d:02d}. Tried:")
            for c in candidates:
                print(f"    - {c}")
            return records

        print(f"  Using CIS file: {cis_file}")
        df = read_parquet_file(cis_file)  # columns normalized to lowercase
