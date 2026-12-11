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

# Initialize SAS session (ensure your config is set up)
try:
    sas = saspy.SASsession(cfgname='default')  # Adjust cfgname if needed
except Exception as e:
    print(f"Failed to connect to SAS: {e}")
    sys.exit(1)


def read_gl_text_file(filepath):
    """Read GL text file with fixed-position parsing matching SAS."""
    with open(filepath, 'r') as f:
        raw = [ln.rstrip('\n') for ln in f]

    if not raw:
        return None

    # Header = first record (SAS: OBS=1)
    header = raw[0]
    yy = header[0:4].strip()
    mm = header[4:6].strip()
    dd = header[6:8].strip()

    data = []
    for line in raw[1:]:
        if not line.strip():
            continue

        # Fixed columns per SAS @ positions (converted to 0-based)
        glitem = line[1:16].strip()
        datex = line[20:28].strip()
        bal_str = line[44:61].strip()
        sign = line[61:62].strip()

        if not glitem:
            continue

        # COMMA17.2 parsing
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

    # Define rules based on SAS code: (ITEM_CODE, [GLITEMs], TARGET_FIELD)
    # TARGET_FIELD: which variable gets the balance (WEEK, LAST, or TOTAL)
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
            ('A1.20', ['F249299K', '49120', '42199', '49120NLF'], 'WEEK'),  # No 42190
            ('B1.18', ['F147600', 'F144611FXSDC'], 'LAST'),
            ('A2.21', ['F143110VCB', 'F143110VFBI', 'F143120ODNVB', 'F143120ODNIB'], 'WEEK'),
            ('B2.21', ['F143620FNFBI'], 'WEEK'),
            ('A2.01', ['F133110ODVIB', 'F13312002CB', 'F132121BBNM'], 'WEEK'),
            ('A2.08', ['37070'], 'WEEK'),
            ('B2.08', ['F137610FXSH', 'F137650FXCDS'], 'WEEK'),
            ('B2.01', ['F133620FNFBI'], 'WEEK'),
        ]

    # Build a lookup: GLITEM -> (ITEM_CODE, TARGET_FIELD)
    lookup = {}
    for item_code, glitems, target in rules:
        for g in glitems:
            lookup[g] = (item_code, target)

    rows = []
    # Iterate over unique GLITEMs present in the file
    for glitem in df_gl['GLITEM'].unique().to_list():
        if glitem in lookup:
            item_code, target = lookup[glitem]
            # Sum balance for this GLITEM
            balance = df_gl.filter(pl.col('GLITEM') == glitem)['BALANCE'].sum()

            # Initialize fields
            week = month = qtr = halfyr = year = last = total = 0.0

            if target == 'WEEK':
                week = balance
            elif target == 'LAST':
                last = balance
            elif target == 'TOTAL':
                total = balance
            # Note: SAS has one case (A1.20 in P1) with "BALANCE = BALANCE" which is redundant.
            # The above captures the effective assignment.

            # SAS computes BALANCE = SUM(WEEK, MONTH, QTR, HALFYR, YEAR, LAST, TOTAL)
            # Since only one is populated, BALANCE equals that value.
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

    # Group by ITEM to aggregate (though SAS does this too via PROC SUMMARY)
    glfilep = glfilep.group_by('ITEM').agg([
        pl.col('WEEK').sum(),
        pl.col('MONTH').sum(),
        pl.col('QTR').sum(),
        pl.col('HALFYR').sum(),
        pl.col('YEAR').sum(),
        pl.col('LAST').sum(),
        pl.col('TOTAL').sum(),
        pl.col('BALANCE').sum()
    ])

    # Rounding: SAS ROUND(x, 1000.) / 1000  ->  round to 3 decimals, NO division by 1000.
    # Actually SAS: ROUND(x, 1000.) means round to nearest 1000, then divide by 1000.
    # Wait, ROUND(x, 1000.) rounds to the nearest 1000 (e.g., 1234 -> 1000).
    # Then / 1000 -> 1. So it's rounding to thousands.
    # Let's re-read: ROUND(x, 1000.)/1000. Yes, it rounds to the nearest 1000, then divides.
    # This is equivalent to (x / 1000).round(0) * 1000 / 1000? No.
    # Actually, ROUND(1234, 1000) = 1000. 1000/1000 = 1.
    # ROUND(1500, 1000) = 2000. 2000/1000 = 2.
    # So it's rounding to the nearest integer after dividing by 1000? No, it's rounding to nearest 1000.
    # To replicate in Python: round(x / 1000) * 1000 / 1000 = round(x / 1000).
    # But SAS ROUND(x, 1000.) is round to nearest multiple of 1000.
    # So the result is (x rounded to nearest 1000) / 1000 = round(x / 1000, 0)? Not exactly.
    # Example: x=1400. ROUND(1400, 1000) = 1000. 1000/1000 = 1.
    # round(1400/1000) = round(1.4) = 1. OK.
    # x=1600. ROUND(1600, 1000) = 2000. 2000/1000 = 2.
    # round(1600/1000) = round(1.6) = 2. OK.
    # So it's equivalent to round(x / 1000).
    # But the user said "ROUND(x, 1000.)/1000" which is rounding to nearest thousand, then dividing by 1000.
    # That yields values in thousands.
    # The previous code used (x / 1000).round(3), which is wrong.
    # Correct: (x / 1000).round(0) or just round(x / 1000).

    glfilep = glfilep.with_columns([
        (pl.col('WEEK') / 1000).round(0).alias('WEEK'),
        (pl.col('MONTH') / 1000).round(0).alias('MONTH'),
        (pl.col('QTR') / 1000).round(0).alias('QTR'),
        (pl.col('HALFYR') / 1000).round(0).alias('HALFYR'),
        (pl.col('YEAR') / 1000).round(0).alias('YEAR'),
        (pl.col('LAST') / 1000).round(0).alias('LAST'),
        (pl.col('TOTAL') / 1000).round(0).alias('TOTAL'),
        (pl.col('BALANCE') / 1000).round(0).alias('BALANCE')
    ])

    print(f"Processed {len(glfilep)} aggregated items for {suffix}")
    return glfilep


def save_to_sas(df_pl, name, libref='STORE'):
    """Convert Polars to Pandas and write to SAS via saspy."""
    if df_pl is None or len(df_pl) == 0:
        print(f"Skipping {name}: empty dataset")
        return

    # saspy requires Pandas DataFrame
    df_pd = df_pl.to_pandas()

    try:
        # df2sd writes to SAS; it overwrites if dataset exists (matching SAS DATA step behavior)
        result = sas.df2sd(df_pd, table=name, libref=libref)
        print(f"✓ Written to {libref}.{name}")
        return result
    except Exception as e:
        print(f"✗ Failed to write {libref}.{name}: {e}")


def main():
    print("=" * 60)
    print("GL FILE PROCESSING STARTED")
    print("=" * 60)
    print(f"Processing date: {reptdate.strftime('%Y-%m-%d')}")

    # Format file path with date
    filepath = GLFILE_TXT.format(reptyear=reptyear, reptmon=reptmon, reptday=reptday)

    if not os.path.exists(filepath):
        print(f"\nERROR: Input file not found: {filepath}")
        sys.exit(77)

    # Read data
    print("\nReading GL text file...")
    df_gl = read_gl_text_file(filepath)

    if df_gl is None:
        print(f"ERROR: Could not read {filepath}")
        sys.exit(77)

    print(f"Read {df_gl.height} rows")

    timestamp = f"{reptyear}{reptmon}{reptday}"

    # Process P1
    df_p1 = process_gl_data(df_gl, 'P1')
    if df_p1 is not None:
        # Split into categories (matching SAS output logic)
        # A1.x -> GLRMP1
        # B1.x except B1.12/B1.14 -> GLFXP1
        # B1.12/B1.14 -> GLRMFXP1
        # A2.x -> GLUTRMP1
        # B2.x -> GLUTFXP1

        glrmp1 = df_p1.filter(pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1) == '1')
        glfxp1 = df_p1.filter(pl.col('ITEM').str.starts_with('B') & pl.col('ITEM').str.slice(1, 1) == '1' & ~pl.col('ITEM').is_in(['B1.12', 'B1.14']))
        glrmfxp1 = df_p1.filter(pl.col('ITEM').is_in(['B1.12', 'B1.14']))
        glutrmp1 = df_p1.filter(pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1) == '2')
        glutfxp1 = df_p1.filter(pl.col('ITEM').str.starts_with('B') & pl.col('ITEM').str.slice(1, 1) == '2')

        save_to_sas(glrmp1, f'GLRMP1{timestamp}')
        save_to_sas(glfxp1, f'GLFXP1{timestamp}')
        save_to_sas(glrmfxp1, f'GLRMFXP1{timestamp}')
        save_to_sas(glutrmp1, f'GLUTRMP1{timestamp}')
        save_to_sas(glutfxp1, f'GLUTFXP1{timestamp}')

    # Process P2
    df_p2 = process_gl_data(df_gl, 'P2')
    if df_p2 is not None:
        glrmp2 = df_p2.filter(pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1) == '1')
        glfxp2 = df_p2.filter(pl.col('ITEM').str.starts_with('B') & pl.col('ITEM').str.slice(1, 1) == '1' & ~pl.col('ITEM').is_in(['B1.12', 'B1.14']))
        glrmfxp2 = df_p2.filter(pl.col('ITEM').is_in(['B1.12', 'B1.14']))
        glutrmp2 = df_p2.filter(pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1) == '2')
        glutfxp2 = df_p2.filter(pl.col('ITEM').str.starts_with('B') & pl.col('ITEM').str.slice(1, 1) == '2')

        save_to_sas(glrmp2, f'GLRMP2{timestamp}')
        save_to_sas(glfxp2, f'GLFXP2{timestamp}')
        save_to_sas(glrmfxp2, f'GLRMFXP2{timestamp}')
        save_to_sas(glutrmp2, f'GLUTRMP2{timestamp}')
        save_to_sas(glutfxp2, f'GLUTFXP2{timestamp}')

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
    finally:
        # Optional: close SAS session
        # sas.endsas()
        pass
