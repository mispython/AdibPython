def find_kapiti_file(prefix, rep_date):
    """Locate BNMK.<prefix><MON><NOWK>.sas7bdat (e.g. k1tbl123.sas7bdat)."""
    stem = f"{prefix}{rep_date['mon']}{rep_date['nowk']}".lower()
    bnmk = PATHS['bnmk']
    for f in os.listdir(bnmk):
        if f.lower() == f"{stem}.sas7bdat":
            return Path(bnmk) / f
    print(f"    !! {stem}.sas7bdat not found in {bnmk}")
    return None
