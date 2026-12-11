def ensure_store_libref(sas, path):
    """Assign STORE libref if not already assigned."""
    res = sas.submit(
        "proc sql noprint; select libname from sashelp.vlibnam "
        "where libname='STORE'; quit;"
    )
    log = (res.get('LOG') or '') if isinstance(res, dict) else str(res or '')
    if "STORE" in log.upper() and "NO ROWS WERE SELECTED" not in log.upper():
        print("STORE libref already assigned.")
        return

    print(f"Assigning STORE libref -> {path}")
    res = sas.submit(f'libname STORE "{path}";')
    log = (res.get('LOG') or '') if isinstance(res, dict) else str(res or '')
    if "ERROR" in log.upper():
        print("LIBNAME failed:")
        print(log)
        sys.exit(77)

    res = sas.submit(
        "proc sql noprint; select path from sashelp.vlibnam "
        "where libname='STORE'; quit;"
    )
    log = (res.get('LOG') or '') if isinstance(res, dict) else str(res or '')
    print(log.strip())


def save_to_sas(df_pl, name, libref='STORE'):
    """Convert Polars to Pandas and write to SAS via saspy (lowercase table name)."""
    if df_pl is None or len(df_pl) == 0:
        print(f"Skipping {libref}.{name}: empty dataset")
        return False

    name = name.lower()
    df_pd = df_pl.to_pandas()

    try:
        res = sas.df2sd(df_pd, table=name, libref=libref)
        log = (res.get('LOG') or '') if isinstance(res, dict) else str(res or '')
        if 'ERROR' in log.upper() or 'NOT ASSIGNED' in log.upper():
            print(f"✗ Failed to write {libref}.{name}")
            print(log)
            return False

        # Force lowercase member name if SAS uppercased it
        sas.submit(f"""
            proc datasets lib={libref} nolist;
              change {name.upper()}={name};
            quit;
        """)

        print(f"✓ Written to {libref}.{name}  ({len(df_pd)} rows)")
        return True
    except Exception as e:
        print(f"✗ Exception writing {libref}.{name}: {e}")
        return False
