import polars as pl
from datetime import datetime, timedelta, date
from pathlib import Path
import sys
import os
import saspy

# Constants — Islamic version
GLFILE_TXT = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDNLGL/IDAILY_NLF_{reptyear}{reptmon}{reptday}")
STORE_DIR  = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIIDNLGL/")

# Use yesterday's date
reptdate = datetime.now() - timedelta(days=1)
reptdate = reptdate.date()
reptyear = reptdate.strftime('%Y')
reptmon  = reptdate.strftime('%m')
reptday  = reptdate.strftime('%d')
rdate    = reptdate.strftime('%d/%m/%y')

# Initialize SAS session
try:
    sas = saspy.SASsession(cfgname='default')
except Exception as e:
    print(f"Failed to connect to SAS: {e}")
    sys.exit(1)


def _parse_ddmmyy8(s: str) -> date:
    return datetime.strptime(s, "%d/%m/%y").date()


def read_gl_text_file_fixed_width(filepath: Path):
    """Read GL text file with fixed-width format (same layout as conventional)."""
    if not filepath.exists():
        raise FileNotFoundError(f"GL file not found: {filepath}")

    with open(filepath, 'r', encoding='ascii') as f:
        raw = [ln.rstrip('\n') for ln in f]

    if not raw:
        return None

    # Header = first record (SAS OBS=1)
    header = raw[0]
    yy = header[0:4].strip()
    mm = header[4:6].strip()
    dd = header[6:8].strip()

    data = []
    for line in raw[1:]:
        if not line.strip():
            continue

        # Fixed columns per SAS @ positions (0-based)
        glitem  = line[1:16].strip()    # SAS @002 $15.
        datex   = line[20:28].strip()   # SAS @021 $8.
        bal_str = line[44:61].strip()   # SAS @045 COMMA17.2
        sign    = line[61:62].strip()   # SAS @062 $1.

        if not glitem:
            continue

        bal_str = bal_str.replace(',', '').strip()
        try:
            balance = float(bal_str) if bal_str else 0.0
        except ValueError:
            balance = 0.0

        if sign == '-':
            balance = -balance

        data.append({
            'YY': yy, 'MM': mm, 'DD': dd,
            'GLITEM': glitem,
            'DATEX': datex,
            'BALANCE': balance,
            'SIGN': sign
        })

    return pl.DataFrame(data) if data else None


def process_gl_data(df_gl, suffix):
    """
    Process GL data for Islamic P1 or P2, strictly following the Islamic script's rules.

    P1:  A1.20 ← 49120, 49120NLF
         A2.21 ← F143120ODNCB, F143120ODNIB
         A2.01 ← F13312002CB, F132121BBNM
         A2.08 ← 37070
    P2:  A1.20 ← 49120, 49120NLF
         A2.14 ← F143120ODNCB, F143120ODNIB
         A2.01 ← F13312002CB, F132121BBNM
         A2.08 ← 37070
    """
    print(f"\nProcessing {suffix}...")

    if suffix == 'P1':
        rules = [
            ('A1.20', ['49120', '49120NLF'], 'WEEK'),
            ('A2.21', ['F143120ODNCB', 'F143120ODNIB'], 'WEEK'),
            ('A2.01', ['F13312002CB', 'F132121BBNM'], 'WEEK'),
            ('A2.08', ['37070'], 'WEEK'),
        ]
    else:  # P2
        rules = [
            ('A1.20', ['49120', '49120NLF'], 'WEEK'),
            ('A2.14', ['F143120ODNCB', 'F143120ODNIB'], 'WEEK'),
            ('A2.01', ['F13312002CB', 'F132121BBNM'], 'WEEK'),
            ('A2.08', ['37070'], 'WEEK'),
        ]

    lookup = {}
    for item_code, glitems, target in rules:
        for g in glitems:
            lookup[g] = (item_code, target)

    rows = []
    for glitem in df_gl['GLITEM'].unique().to_list():
        if glitem in lookup:
            item_code, target = lookup[glitem]
            balance = df_gl.filter(pl.col('GLITEM').eq(glitem))['BALANCE'].sum()

            week = month = qtr = halfyr = year = last = total = 0.0
            if target == 'WEEK':
                week = balance
            elif target == 'LAST':
                last = balance
            elif target == 'TOTAL':
                total = balance

            bal_calc = sum([week, month, qtr, halfyr, year, last, total])

            rows.append({
                'ITEM': item_code,
                'WEEK': week,
                'MONTH': month,
                'QTR': qtr,
                'HALFYR': halfyr,
                'YEAR': year,
                'LAST': last,
                'TOTAL': total,
                'BALANCE': bal_calc
            })

    if not rows:
        print(f"No data matched for {suffix}")
        return None

    glfilep = pl.DataFrame(rows)

    # Aggregate by ITEM (mirrors PROC SUMMARY NWAY)
    glfilep = glfilep.group_by('ITEM').agg([
        pl.col('WEEK').sum(),
        pl.col('MONTH').sum(),
        pl.col('QTR').sum(),
        pl.col('HALFYR').sum(),
        pl.col('YEAR').sum(),
        pl.col('LAST').sum(),
        pl.col('TOTAL').sum(),
        pl.col('BALANCE').sum()
    ]).sort('ITEM')

    # SAS: ROUND(x, 1000.) / 1000
    glfilep = glfilep.with_columns([
        (pl.col('WEEK')    / 1000).round(0).alias('WEEK'),
        (pl.col('MONTH')   / 1000).round(0).alias('MONTH'),
        (pl.col('QTR')     / 1000).round(0).alias('QTR'),
        (pl.col('HALFYR')  / 1000).round(0).alias('HALFYR'),
        (pl.col('YEAR')    / 1000).round(0).alias('YEAR'),
        (pl.col('LAST')    / 1000).round(0).alias('LAST'),
        (pl.col('TOTAL')   / 1000).round(0).alias('TOTAL'),
        (pl.col('BALANCE') / 1000).round(0).alias('BALANCE'),
    ])

    print(f"Processed {len(glfilep)} aggregated items for {suffix}")
    return glfilep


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


def split_and_save(df, part, timestamp):
    """
    Islamic split — no B-items, only A-codes:
      GLRMP  (A1.x)  -> GLRMP{part}{ts}
      GLUTRM (A2.x)  -> GLUTRM{part}{ts}
      GLFXP  (other, second char '1')
      GLUTFX (other, second char '2')
    Only A-codes exist in the Islamic version, so GLFXP/GLUTFX will be empty and skipped.
    """
    if df is None or len(df) == 0:
        print(f"No data to split for part {part}")
        return

    glrmp   = df.filter(pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1).eq('1'))
    glfxp   = df.filter(~pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1).eq('1'))
    glutrmp = df.filter(pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1).eq('2'))
    glutfxp = df.filter(~pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1).eq('2'))

    save_to_sas(glrmp,   f'glrmp{part}{timestamp}')
    save_to_sas(glfxp,   f'glfxp{part}{timestamp}')
    save_to_sas(glutrmp, f'glutrmp{part}{timestamp}')
    save_to_sas(glutfxp, f'glutfxp{part}{timestamp}')


def main():
    print("=" * 60)
    print("ISLAMIC GL PROCESSING STARTED (EIIDNLGL)")
    print("=" * 60)
    print(f"Processing date: {reptdate}")

    STORE_DIR.mkdir(parents=True, exist_ok=True)

    ensure_store_libref(sas, str(STORE_DIR))

    filepath = Path(str(GLFILE_TXT).format(
        reptyear=reptyear, reptmon=reptmon, reptday=reptday
    ))
    print(f"Input file: {filepath}")

    if not filepath.exists():
        print(f"\nERROR: Input file not found: {filepath}")
        sys.exit(77)

    print("\nReading GL text file...")
    df_gl = read_gl_text_file_fixed_width(filepath)

    if df_gl is None:
        print(f"ERROR: Could not read {filepath}")
        sys.exit(77)

    print(f"Read {df_gl.height} rows")

    # GL date gate (mirrors %MACRO PROCESS %IF "&GL"="&RDATE")
    try:
        gl_date = _parse_ddmmyy8(df_gl.select("DATEX").row(0)[0])
    except Exception:
        gl_date = reptdate

    gl_fmt = gl_date.strftime('%d/%m/%y')
    print(f"GL Date from file: {gl_fmt}")
    print(f"REPT Date:         {rdate}")

    if gl_fmt != rdate:
        print(f"THE GLFILE EXTRACTION IS NOT DATED {rdate}")
        sys.exit(77)

    timestamp = f"{reptyear}{reptmon}{reptday}"

    print("\n" + "=" * 60)
    print("Processing Islamic P1")
    print("=" * 60)
    df_p1 = process_gl_data(df_gl, 'P1')
    split_and_save(df_p1, '1', timestamp)

    print("\n" + "=" * 60)
    print("Processing Islamic P2")
    print("=" * 60)
    df_p2 = process_gl_data(df_gl, 'P2')
    split_and_save(df_p2, '2', timestamp)

    # Confirm on-disk files
    if STORE_DIR.exists():
        files = sorted(f for f in STORE_DIR.iterdir() if f.suffix.lower() == '.sas7bdat')
        print(f"\n{len(files)} .sas7bdat file(s) in {STORE_DIR}:")
        for f in files:
            size = f.stat().st_size
            print(f"  • {f.name}  ({size:,} bytes)")

    print("\n" + "=" * 60)
    print("ISLAMIC PROCESSING COMPLETE!")
    print("=" * 60)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nInterrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"\nERROR: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
