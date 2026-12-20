def read_walk_and_templ(rep_date):
    """Read WALK (flat file DAILY_NLF<YYYYMMDD> under PATHS['walk'])
    and TEMPL.TXT (under PATHS['list'])."""
    walk_records = []
    templ_records = []

    # --- WALK: flat file with no extension, e.g. DAILY_NLF20261219 ---
    walk_name = WALK_PATTERN.format(yyyy=rep_date['year'],
                                    mm=rep_date['mon'],
                                    dd=rep_date['day'],
                                    rptdt=rep_date['rptdt'])
    walk_files = sorted(glob.glob(os.path.join(PATHS['walk'], walk_name)))
    if walk_files:
        print(f"    Using WALK file: {walk_files[-1]}")
        walk_records = read_walk_file(walk_files[-1])
    else:
        print(f"  No WALK file matching '{walk_name}' in {PATHS['walk']}")

    # --- TEMPL: unchanged, still under PATHS['list'] ---
    templ_files = glob.glob(f"{PATHS['list']}templ*.txt")
    if templ_files:
        templ_records = read_templ_file(templ_files[0])
    else:
        print(f"  No TEMPL.TXT files found in {PATHS['list']}")

    return walk_records, templ_records
