import polars as pl
from datetime import datetime, timedelta
import sys
import os
import saspy

# Constants
GLFILE_TXT = '/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDNLGL/DAILY_NLF_{reptyear}{reptmon}{reptday}'
STORE_DIR = '/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDNLGL/'

# Use yesterday's date
reptdate = datetime.now() - timedelta(days=1)
reptyear = reptdate.strftime('%Y')
reptmon = reptdate.strftime('%m')
reptday = reptdate.strftime('%d')

# Initialize SAS session
try:
    sas = saspy.SASsession(cfgname='default')
except Exception as e:
    print(f"Failed to connect to SAS: {e}")
    sys.exit(1)


def read_gl_text_file(filepath):
    """Read GL text file with fixed-position parsing matching SAS."""
    with open(filepath, 'r') as f:
        raw = [ln.rstrip('\n') for ln in f]

    if not raw:
        return None

    header = raw[0]
    yy = header[0:4].strip()
    mm = header[4:6].strip()
    dd = header[6:8].strip()

    data = []
    for line in raw[1:]:
        if not line.strip():
            continue

        glitem  = line[1:16].strip()
        datex   = line[20:28].strip()
        bal_str = line[44:61].strip()
        sign    = line[61:62].strip()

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
    """Process GL data for P1 or P2, strictly following SAS rules."""
    print(f"\nProcessing {suffix}...")

    if suffix == 'P1':
        rules = [
            ('B1.12', ['F142630C'], 'TOTAL'),
            ('B1.14', ['42699'], 'WEEK'),
            ('A1.18', ['44111', 'F147100'], 'LAST'),
            ('A1.20', ['F249299K', '49120', '42199', '49120NLF', '42190'], 'WEEK'),
            ('B1.18', ['F144611FXSDC', 'F147600'], 'LAST'),
            ('A2.21', ['F143110VCB', 'F143110VFBI', 'F143120ODNVB', 'F143120ODNIB'], 'WEEK'),
            ('B2.21', ['F143620FNFBI'], 'WEEK'),
            ('A2.01', ['F133110ODVIB', 'F13312002CB', 'F132121BBNM'], 'WEEK'),
            ('A2.08', ['37070'], 'WEEK'),
            ('B2.08', ['F137610FXSH', 'F137650FXCDS'], 'WEEK'),
            ('B2.01', ['F133620FNFBI'], 'WEEK'),
        ]
    else:  # P2
        rules = [
            ('B1.12', ['F142630C'], 'TOTAL'),
            ('B1.14', ['42699'], 'WEEK'),
            ('A1.18', ['44111', 'F147100'], 'LAST'),
            ('A1.20', ['F249299K', '49120', '42199', '49120NLF'], 'WEEK'),
            ('B1.18', ['F147600', 'F144611FXSDC'], 'LAST'),
            ('A2.21', ['F143110VCB', 'F143110VFBI', 'F143120ODNVB', 'F143120ODNIB'], 'WEEK'),
            ('B2.21', ['F143620FNFBI'], 'WEEK'),
            ('A2.01', ['F133110ODVIB', 'F13312002CB', 'F132121BBNM'], 'WEEK'),
            ('A2.08', ['37070'], 'WEEK'),
            ('B2.08', ['F137610FXSH', 'F137650FXCDS'], 'WEEK'),
            ('B2.01', ['F133620FNFBI'], 'WEEK'),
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
    log = sas.submitLST(
        "proc sql noprint; select libname from sashelp.vlibnam where libname='STORE'; quit;"
    )
    if "STORE" not in log.upper():
        print(f"Assigning STORE libref -> {path}")
        res = sas.submit(f'libname STORE "{path}";')
        if 'ERROR' in res.get('LOG', '').upper():
            print("LIBNAME failed:")
            print(res.get('LOG'))
            sys.exit(77)
    else:
        print("STORE libref already assigned.")


def save_to_sas(df_pl, name, libref='STORE'):
    """Convert Polars to Pandas and write to SAS via saspy (lowercase table name)."""
    if df_pl is None or len(df_pl) == 0:
        print(f"Skipping {libref}.{name}: empty dataset")
        return False

    name = name.lower()  # force lowercase member
    df_pd = df_pl.to_pandas()

    try:
        res = sas.df2sd(df_pd, table=name, libref=libref)
        log = getattr(res, 'LOG', '') or ''
        if 'ERROR' in log.upper() or 'not assigned' in log.lower():
            print(f"✗ Failed to write {libref}.{name}")
            print(log)
            return False

        # Belt-and-braces: if the SAS engine uppercased the member,
        # rename it to lowercase on disk (harmless if it's already lowercase).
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
    """part: '1' or '2'. All output names are lowercase."""
    if df is None or len(df) == 0:
        print(f"No data to split for part {part}")
        return

    glrmp   = df.filter(pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1).eq('1'))
    glfxp   = df.filter(pl.col('ITEM').str.starts_with('B') & pl.col('ITEM').str.slice(1, 1).eq('1') & ~pl.col('ITEM').is_in(['B1.12', 'B1.14']))
    glrmfxp = df.filter(pl.col('ITEM').is_in(['B1.12', 'B1.14']))
    glutrmp = df.filter(pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1).eq('2'))
    glutfxp = df.filter(pl.col('ITEM').str.starts_with('B') & pl.col('ITEM').str.slice(1, 1).eq('2'))

    save_to_sas(glrmp,   f'glrmp{part}{timestamp}')
    save_to_sas(glfxp,   f'glfxp{part}{timestamp}')
    save_to_sas(glrmfxp, f'glrmfxp{part}{timestamp}')
    save_to_sas(glutrmp, f'glutrmp{part}{timestamp}')
    save_to_sas(glutfxp, f'glutfxp{part}{timestamp}')


def main():
    print("=" * 60)
    print("GL FILE PROCESSING STARTED")
    print("=" * 60)
    print(f"Processing date: {reptdate.strftime('%Y-%m-%d')}")

    ensure_store_libref(sas, STORE_DIR)

    filepath = GLFILE_TXT.format(reptyear=reptyear, reptmon=reptmon, reptday=reptday)
    print(f"Input file: {filepath}")

    if not os.path.exists(filepath):
        print(f"\nERROR: Input file not found: {filepath}")
        sys.exit(77)

    print("\nReading GL text file...")
    df_gl = read_gl_text_file(filepath)

    if df_gl is None:
        print(f"ERROR: Could not read {filepath}")
        sys.exit(77)

    print(f"Read {df_gl.height} rows")

    timestamp = f"{reptyear}{reptmon}{reptday}"

    print("\n" + "=" * 60)
    print("Processing P1")
    print("=" * 60)
    df_p1 = process_gl_data(df_gl, 'P1')
    split_and_save(df_p1, '1', timestamp)

    print("\n" + "=" * 60)
    print("Processing P2")
    print("=" * 60)
    df_p2 = process_gl_data(df_gl, 'P2')
    split_and_save(df_p2, '2', timestamp)

    # Verify on disk
    if os.path.exists(STORE_DIR):
        files = sorted(f for f in os.listdir(STORE_DIR) if f.lower().endswith('.sas7bdat'))
        print(f"\n{len(files)} .sas7bdat file(s) in {STORE_DIR}:")
        for f in files:
            size = os.path.getsize(os.path.join(STORE_DIR, f))
            print(f"  • {f}  ({size:,} bytes)")

    print("\n" + "=" * 60)
    print("PROCESSING COMPLETE!")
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
