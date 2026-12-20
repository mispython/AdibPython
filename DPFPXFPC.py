    print("\n3. Processing KALMLIQ (build_kalmliq: K1TBL + K3TBL)...")
    k1_path = find_kapiti_file('k1tbl', rep_date)
    k3_path = find_kapiti_file('k3tbl', rep_date)

    treasury_records = []
    if k1_path is None or k3_path is None:
        print("  !! K1TBL/K3TBL not available - treasury items will be EMPTY")
    else:
        ktbl, dist_summary = build_kalmliq(
            k1_path, k3_path, rep_date['date'],
            rep_date['year'], rep_date['month'], rep_date['day_of_month'],
            rep_date['days_in_month'], inst=inst
        )
        print(f"  KTBLALL rows: {len(ktbl):,}")
        treasury_records = ktbl_to_records(ktbl, rep_date)

        if len(dist_summary):
            dist_file = f"{PATHS['output']}kalmliq_dist{rep_date['day']}.csv"
            dist_summary.write_csv(dist_file)
            print(f"  Distribution profile ({len(dist_summary)} rows) -> {dist_file}")
    print(f"  Total treasury records: {len(treasury_records):,}")
