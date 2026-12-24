    # ---- CRA_EQ (EQRT.CRA{yy}{mm}{dd}) - supplies RMCRA/FXCRA rows ----
    try:
        cra_eq_path = get_input_path("CRA_EQ", date_vars)
        if os.path.exists(cra_eq_path):
            cra_eq = load_sas_file_fast(cra_eq_path)
            print(f"  [OK] Loaded CRA_EQ: {len(cra_eq):,} rows")

            rename_map = {
                "DEALREF": "TICKETNO",
                "CURRENCY": "INVCURR",
                "PAY_RATE_FUND": "DCIRT",
                "VALUE_DT": "STARTDT",
                "MATURE_DT": "MATDT",
                "ORI_TENURE_DAY": "TENOR",
                "INT_PAY_FUND": "ACCINT",
            }
            cra_eq = cra_eq.rename({k: v for k, v in rename_map.items() if k in cra_eq.columns})

            # DEBUG
            print("  [DEBUG] CRA_EQ columns:", cra_eq.columns)
            if 'CUSTFISS' in cra_eq.columns:
                print("  [DEBUG] CUSTFISS dtype/sample:", cra_eq['CUSTFISS'].dtype,
                      cra_eq['CUSTFISS'].head(11).to_list())
            if 'STARTDT' in cra_eq.columns:
                print("  [DEBUG] STARTDT dtype/sample:", cra_eq['STARTDT'].dtype,
                      cra_eq['STARTDT'].head(11).to_list())
            if 'MATDT' in cra_eq.columns:
                print("  [DEBUG] MATDT dtype/sample:", cra_eq['MATDT'].dtype,
                      cra_eq['MATDT'].head(11).to_list())
            if 'INVCURR' in cra_eq.columns:
                print("  [DEBUG] INVCURR sample:", cra_eq['INVCURR'].head(11).to_list())

            # CUSTCODE = INPUT(CUSTFISS, 2.)
            if 'CUSTFISS' in cra_eq.columns:
                cra_eq = cra_eq.with_columns(
                    pl.col('CUSTFISS').cast(pl.Utf8).str.strip_chars().str.slice(0, 2)
                      .cast(pl.Int64, strict=False).alias('CUSTCODE')
                )

            # SAS numeric dates: compare numerically against today_sas
            today_sas = (today - date(1960, 1, 1)).days

            # Normalize STARTDT/MATDT to numeric SAS days (if they aren't already)
            for col in ('STARTDT', 'MATDT'):
                if col in cra_eq.columns:
                    dtype = cra_eq[col].dtype
                    if dtype == pl.Date or str(dtype).startswith('Datetime'):
                        cra_eq = cra_eq.with_columns(
                            (pl.col(col).cast(pl.Date) - pl.lit(date(1960, 1, 1)))
                              .dt.total_days().cast(pl.Int64).alias(col)
                        )
                    elif dtype == pl.Utf8:
                        cra_eq = cra_eq.with_columns(
                            pl.col(col).str.strptime(pl.Date, "%Y-%m-%d", strict=False)
                              .map_elements(
                                  lambda d: (d - date(1960, 1, 1)).days if d else None,
                                  return_dtype=pl.Int64)
                              .alias(col)
                        )

            before = len(cra_eq)
            if all(c in cra_eq.columns for c in ('STARTDT', 'MATDT', 'CUSTCODE')):
                # Individual test counts for debugging
                n_start = len(cra_eq.filter(pl.col('STARTDT') <= today_sas))
                n_mat   = len(cra_eq.filter(today_sas < pl.col('MATDT')))
                n_cust  = len(cra_eq.filter(pl.col('CUSTCODE') >= REPORT_CONFIG['MIN_CUSTCODE']))
                print(f"  [DEBUG] pass STARTDT<={today_sas}: {n_start}/{len(cra_eq)}")
                print(f"  [DEBUG] pass {today_sas}<MATDT: {n_mat}/{len(cra_eq)}")
                print(f"  [DEBUG] pass CUSTCODE>={REPORT_CONFIG['MIN_CUSTCODE']}: {n_cust}/{len(cra_eq)}")

                cra_eq = cra_eq.filter(
                    (pl.col('STARTDT') <= today_sas)
                    & (today_sas < pl.col('MATDT'))
                    & (pl.col('CUSTCODE') >= REPORT_CONFIG['MIN_CUSTCODE'])
                )
            print(f"  [OK] CRA_EQ after date+custcode filter: {before:,} -> {len(cra_eq):,}")
            if len(cra_eq) > 0 and 'INVCURR' in cra_eq.columns:
                myr_n = len(cra_eq.filter(pl.col('INVCURR').cast(pl.Utf8).str.strip_chars() == 'MYR'))
                fcy_n = len(cra_eq.filter(pl.col('INVCURR').cast(pl.Utf8).str.strip_chars() != 'MYR'))
                print(f"  [OK] CRA_EQ split: MYR={myr_n}, FCY={fcy_n}")

            # Convert surviving rows' SAS numeric dates back to ISO strings for
            # downstream formatting (format_ddmmyy8 expects "yyyy-mm-dd").
            for col in ('STARTDT', 'MATDT'):
                if col in cra_eq.columns and cra_eq[col].dtype in (pl.Float64, pl.Int32, pl.Int64):
                    cra_eq = cra_eq.with_columns(
                        pl.col(col).map_elements(_sas_date_to_iso, return_dtype=pl.Utf8).alias(col)
                    )

            cra_eq = cra_eq.with_columns([
                pl.lit('Outstanding').alias('STATUSIND'),
                pl.lit(0.0).alias('PREMPAID'),
                (pl.col('ACCINT') * -1).alias('ACCINT'),
            ])

            if 'INVCURR' in cra_eq.columns:
                cra_eq = cra_eq.with_columns(
                    pl.when(pl.col('INVCURR').cast(pl.Utf8).str.strip_chars() == 'MYR')
                      .then(pl.col('FACE_VALUE_FINAL_STRUC'))
                      .otherwise(pl.col('FACE_VALUE_FINAL_STRUC_MYR'))
                      .alias('INVAMT')
                )
        else:
            print(f"  [WARN] CRA_EQ file not found: {cra_eq_path} - skipping")
            cra_eq = pl.DataFrame()
    except Exception as e:
        print(f"  [WARN] Error loading CRA_EQ: {e} - skipping")
        cra_eq = pl.DataFrame()
