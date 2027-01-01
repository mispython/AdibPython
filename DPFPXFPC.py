import polars as pl
import pyreadstat
from pathlib import Path
from datetime import datetime, timedelta

# ---------------------------------------------------------------------------
# Dataset naming knobs
#   - CIS file:   cisr1ln<MM><WK><YY>.sas7bdat   (2-digit year!)
#   - Loan file:  <LOAN_PREFIX><MM><WK>.sas7bdat (no year)
# ---------------------------------------------------------------------------
LOAN_PREFIX = "iloan"          # Islamic loan dataset
# LOAN_PREFIX = "loan"         # <- use this if Islamic data lives under loan*.sas7bdat


def eiihptop():
    """Islamic bank version of EIMHPTOP - using SAS datasets directly"""
    base = Path.cwd()
    loan_path = Path("/dwh/dwh_m/tempsource/ln")
    cis_path = Path("/dwh/rs_cis")

    output_path = Path("/host_pq/mis/output/report/EIMHPTOP/HPCOLD_ISLAMIC.txt")
    print(f"Output will be saved to: {output_path}")

    # Hardcode REPTDATE (current date - 1 day)
    reptdate = datetime.now().date() - timedelta(days=1)
    reptday = reptdate.day

    # SAS SELECT logic for weeks
    if reptday == 8:
        wk, wk1 = '1', '4'
    elif reptday == 15:
        wk, wk1 = '2', '1'
    elif reptday == 22:
        wk, wk1 = '3', '2'
    else:
        wk, wk1 = '4', '3'

    mm = reptdate.month
    if wk == '1':
        mm1 = mm - 1 if mm > 1 else 12
    else:
        mm1 = mm

    reptmon = f"{mm:02d}"
    reptmon1 = f"{mm1:02d}"
    reptyear = reptdate.strftime("%Y")   # 4-digit, for display/logging
    reptyear2 = reptdate.strftime("%y")  # 2-digit, used in CIS filename
    rdate = reptdate.strftime("%d/%m/%y")

    print("EIIHPTOP - Islamic Bank Top Accounts")
    print(f"NOWK: {wk}, NOWK1: {wk1}, REPTMON: {reptmon}, "
          f"REPTYEAR: {reptyear}, RDATE: {rdate}")

    # HPD products
    hpd_products = [5.0, 15.0, 61.0, 70.0, 71.0, 200.0, 205.0, 210.0, 212.0, 216.0]

    # ------------------------------------------------------------------
    # 1. CIS INFO
    # ------------------------------------------------------------------
    # CIS naming uses 2-digit year: cisr1ln<MM><WK><YY>.sas7bdat
    #   e.g. cisr1ln12426.sas7bdat  (Dec, week 4, year 2026)
    cis_file_name = f"cisr1ln{reptmon}{wk}{reptyear2}.sas7bdat"
    hpcis_df = pl.DataFrame(
        schema={"ACCTNO": pl.String, "ICNO": pl.String, "CUSTNAME": pl.String}
    )
    cis_ok = False
    try:
        cis_df, meta = pyreadstat.read_sas7bdat(str(cis_path / cis_file_name))
        cis_df = pl.from_pandas(cis_df)

        hpcis_df = cis_df.filter(
            (~pl.col("CACCCODE").is_in(["017", "021", "028"])) &
            (pl.col("SECCUST") == "901")
        )
        # Coalesce NEWIC -> OLDIC, treating null/blank NEWIC as missing
        hpcis_df = hpcis_df.with_columns(
            pl.when(
                pl.col("NEWIC").is_not_null() & (pl.col("NEWIC") != "")
            )
            .then(pl.col("NEWIC"))
            .otherwise(pl.col("OLDIC"))
            .alias("ICNO")
        ).select(["ACCTNO", "ICNO", "CUSTNAME"])

        # ---- Normalize join key to String ----
        hpcis_df = hpcis_df.with_columns(
            pl.col("ACCTNO").cast(pl.String, strict=False).str.strip_chars()
            .alias("ACCTNO")
        )
        cis_ok = True
        print(f"CIS file: {cis_file_name}")
        print(f"CIS sample size: {len(hpcis_df)} records")
    except Exception as e:
        print(f"Error reading CIS ({cis_file_name}): {e}")

    # ------------------------------------------------------------------
    # 2. Loan / HP accounts
    # ------------------------------------------------------------------
    loan_file_name = f"{LOAN_PREFIX}{reptmon}{wk}.sas7bdat"
    try:
        hpacc_df, meta = pyreadstat.read_sas7bdat(str(loan_path / loan_file_name))
        hpacc_df = pl.from_pandas(hpacc_df)
        print(f"HPACC sample size: {len(hpacc_df)} records  ({loan_file_name})")

        need_cols = [
            "ACCTNO", "NOTENO", "PRODUCT", "BORSTAT", "BALANCE",
            "BLDATE", "ISSUEDT", "MTHARR", "BRANCH",
        ]

        if "MTHARR" in hpacc_df.columns:
            print("MTHARR column already exists in the data")
            hpacc_df = hpacc_df.select(need_cols)
        else:
            thisdate = datetime(reptdate.year, reptdate.month, reptdate.day)
            sas_base = datetime(1960, 1, 1)

            bldate_expr = pl.col("BLDATE").cast(pl.Float64, strict=False)
            thisdate_days = (thisdate - sas_base).days
            daydiff_expr = (pl.lit(thisdate_days) - bldate_expr).fill_null(0)

            mtharr_expr = (
                pl.when(bldate_expr.is_null() | (bldate_expr <= 0))
                .then(pl.lit(0))
                .when(daydiff_expr > 729).then((daydiff_expr / 365.0 * 12).cast(pl.Int64))
                .when(daydiff_expr > 698).then(pl.lit(23))
                .when(daydiff_expr > 668).then(pl.lit(22))
                .when(daydiff_expr > 638).then(pl.lit(21))
                .when(daydiff_expr > 608).then(pl.lit(20))
                .when(daydiff_expr > 577).then(pl.lit(19))
                .when(daydiff_expr > 547).then(pl.lit(18))
                .when(daydiff_expr > 516).then(pl.lit(17))
                .when(daydiff_expr > 486).then(pl.lit(16))
                .when(daydiff_expr > 456).then(pl.lit(15))
                .when(daydiff_expr > 424).then(pl.lit(14))
                .when(daydiff_expr > 394).then(pl.lit(13))
                .when(daydiff_expr > 364).then(pl.lit(12))
                .when(daydiff_expr > 333).then(pl.lit(11))
                .when(daydiff_expr > 303).then(pl.lit(10))
                .when(daydiff_expr > 273).then(pl.lit(9))
                .when(daydiff_expr > 243).then(pl.lit(8))
                .when(daydiff_expr > 213).then(pl.lit(7))
                .when(daydiff_expr > 182).then(pl.lit(6))
                .when(daydiff_expr > 151).then(pl.lit(5))
                .when(daydiff_expr > 121).then(pl.lit(4))
                .when(daydiff_expr > 91).then(pl.lit(3))
                .when(daydiff_expr > 61).then(pl.lit(2))
                .when(daydiff_expr > 30).then(pl.lit(1))
                .otherwise(pl.lit(0))
                .cast(pl.Int64)
                .alias("MTHARR")
            )

            hpacc_df = hpacc_df.with_columns(mtharr_expr).select(need_cols)

        hpacc_df = hpacc_df.with_columns(pl.col("MTHARR").fill_null(0))

        # ---- Normalize join key to String ----
        hpacc_df = hpacc_df.with_columns(
            pl.col("ACCTNO").cast(pl.String, strict=False).str.strip_chars()
            .alias("ACCTNO")
        )

        print(f"PRODUCT column type: {hpacc_df['PRODUCT'].dtype}")
        print(f"PRODUCT unique values: {hpacc_df['PRODUCT'].unique().to_list()[:10]}")
        print(f"BRANCH unique values: {hpacc_df['BRANCH'].unique().to_list()[:10]}")
    except Exception as e:
        print(f"File not found or error reading: {loan_file_name} - {e}")
        return

    # Filter for HPD products and balance > 0
    hpacc_df = hpacc_df.filter(
        (pl.col("PRODUCT").is_in(hpd_products)) &
        (pl.col("BALANCE") > 0)
    )
    print(f"After filtering: {len(hpacc_df)} records")

    if hpacc_df.is_empty():
        print("No records match the product filters. Exiting.")
        return

    # ------------------------------------------------------------------
    # 3. Branch abbreviation lookup
    # ------------------------------------------------------------------
    brhdata_df = None
    try:
        lkp_branch_paths = [
            base / "LKP_BRANCH",
            base / "LKP_BRANCH.txt",
            base / "LKP_BRANCH.dat",
            loan_path / "LKP_BRANCH",
            loan_path / "LKP_BRANCH.txt",
            cis_path / "LKP_BRANCH",
            cis_path / "LKP_BRANCH.txt",
            base / "../LKP_BRANCH",
            base / "../../LKP_BRANCH",
        ]

        lkp_found = False
        for lkp_branch_path in lkp_branch_paths:
            if lkp_branch_path.exists():
                print(f"Found LKP_BRANCH at: {lkp_branch_path}")

                sas_candidate = lkp_branch_path
                if sas_candidate.suffix != ".sas7bdat":
                    sas_candidate = lkp_branch_path.with_suffix(".sas7bdat")

                if sas_candidate.exists():
                    try:
                        brhdata_df, meta = pyreadstat.read_sas7bdat(str(sas_candidate))
                        brhdata_df = pl.from_pandas(brhdata_df)
                        lkp_found = True
                        print(f"Read LKP_BRANCH as SAS dataset with {len(brhdata_df)} records")
                        break
                    except Exception as e:
                        print(f"Error reading as SAS: {e}")
                        continue

                try:
                    with open(lkp_branch_path, "r") as f:
                        lines = f.readlines()
                    first_line = lines[0].strip() if lines else ""
                    start_idx = 1 if (
                        "BRANCH" in first_line.upper()
                        or "BRABBR" in first_line.upper()
                    ) else 0

                    brh_lines = []
                    for line in lines[start_idx:]:
                        if not line.strip():
                            continue
                        if "\t" in line:
                            parts = line.strip().split("\t")
                        elif "," in line:
                            parts = line.strip().split(",")
                        else:
                            parts = [p for p in line.strip().split(" ") if p]
                        if len(parts) < 2:
                            continue
                        try:
                            if parts[0].replace(".", "").isdigit():
                                branch = float(parts[0]) if "." in parts[0] else int(parts[0])
                                brabbr = parts[1].strip()
                            else:
                                branch = float(parts[1]) if "." in parts[1] else int(parts[1])
                                brabbr = parts[0].strip()
                            brh_lines.append({"BRANCH": branch, "BRABBR": brabbr})
                        except (ValueError, IndexError):
                            continue

                    if brh_lines:
                        brhdata_df = pl.DataFrame(brh_lines)
                        lkp_found = True
                        print(f"Read LKP_BRANCH as flat file with {len(brhdata_df)} records")
                        break
                except Exception as e:
                    print(f"Error reading as flat file: {e}")
                    continue

        if not lkp_found or brhdata_df is None or brhdata_df.is_empty():
            print("LKP_BRANCH file not found or empty - using branch codes without abbreviation")
            unique_branches = hpacc_df["BRANCH"].unique().to_list()
            brh_lines = []
            for branch in unique_branches:
                if branch is None:
                    continue
                if isinstance(branch, float) and branch.is_integer():
                    branch_int = int(branch)
                elif isinstance(branch, (int, float)):
                    branch_int = int(branch)
                else:
                    branch_int = branch
                brh_lines.append({"BRANCH": branch, "BRABBR": f"BR{branch_int}"})
            brhdata_df = pl.DataFrame(brh_lines)
            print(f"Created default branch mapping with {len(brhdata_df)} records")

    except Exception as e:
        print(f"Error reading LKP_BRANCH: {e}")
        unique_branches = hpacc_df["BRANCH"].unique().to_list()
        brh_lines = []
        for branch in unique_branches:
            if branch is None:
                continue
            if isinstance(branch, float) and branch.is_integer():
                branch_int = int(branch)
            elif isinstance(branch, (int, float)):
                branch_int = int(branch)
            else:
                branch_int = branch
            brh_lines.append({"BRANCH": branch, "BRABBR": f"BR{branch_int}"})
        brhdata_df = pl.DataFrame(brh_lines)
        print(f"Created default branch mapping with {len(brhdata_df)} records")

    if brhdata_df is not None and not brhdata_df.is_empty():
        brhdata_df = brhdata_df.with_columns(pl.col("BRANCH").cast(pl.Float64))
        hpacc_df = hpacc_df.with_columns(pl.col("BRANCH").cast(pl.Float64))
        hpacc_df = hpacc_df.sort("BRANCH")
        brhdata_df = brhdata_df.sort("BRANCH")
        hpacc_df = hpacc_df.join(brhdata_df, on="BRANCH", how="left")
    else:
        hpacc_df = hpacc_df.with_columns(pl.lit("UNK").alias("BRABBR"))

    # ------------------------------------------------------------------
    # 4. Merge with CIS
    # ------------------------------------------------------------------
    if not cis_ok or hpcis_df.is_empty():
        print(
            "FATAL: CIS data unavailable/empty "
            f"({cis_file_name}). Cannot join account holders. Exiting."
        )
        return

    hpcis_df = hpcis_df.sort("ACCTNO")
    hpacc_df = hpacc_df.sort("ACCTNO")
    hpacc_df = hpacc_df.join(hpcis_df, on="ACCTNO", how="inner")

    if hpacc_df.is_empty():
        print("No data after merging with CIS. Exiting.")
        return

    print(f"After CIS merge: {len(hpacc_df)} records")

    # ------------------------------------------------------------------
    # 5. Summarize by BRANCH and ICNO
    # ------------------------------------------------------------------
    hpacc_df = hpacc_df.sort(["BRANCH", "ICNO"])
    hpic_df = hpacc_df.group_by(["BRANCH", "ICNO"]).agg(
        pl.sum("BALANCE").alias("BALANCE_SUM")
    )

    # ------------------------------------------------------------------
    # 6. Top 10 customers per branch
    # ------------------------------------------------------------------
    hpic_df = hpic_df.sort(
        ["BRANCH", "BALANCE_SUM"], descending=[False, True]
    )
    hpic_df = hpic_df.with_columns(
        pl.int_range(1, pl.len() + 1).over("BRANCH").alias("N")
    ).filter(pl.col("N") <= 10)

    hpic_df = hpic_df.rename({"BALANCE_SUM": "TOTBAL"}).sort(["BRANCH", "ICNO"])
    hpacc_df = hpacc_df.sort(["BRANCH", "ICNO"])
    hpacc1_df = hpacc_df.join(
        hpic_df.select(["BRANCH", "ICNO", "TOTBAL"]),
        on=["BRANCH", "ICNO"], how="inner",
    )

    hpacc1_df = hpacc1_df.with_columns([
        pl.col("MTHARR").fill_null(0),
        pl.col("BALANCE").fill_null(0),
        pl.col("CUSTNAME").fill_null(""),
        pl.col("PRODUCT").fill_null(""),
        pl.col("BORSTAT").fill_null(""),
        pl.col("ISSUEDT").fill_null(0),
    ])

    hpacc1_df = hpacc1_df.sort(
        ["BRANCH", "TOTBAL", "ICNO", "ACCTNO"],
        descending=[False, True, False, False],
    )

    # ------------------------------------------------------------------
    # 7. Generate Islamic bank report
    # ------------------------------------------------------------------
    generate_islamic_hp_report(hpacc1_df, rdate, output_path)
    print(f"Processing complete. Top {len(hpacc1_df)} records identified.")
    print(f"Report saved to: {output_path}")


# ---------------------------------------------------------------------------
# Report formatting constants
# ---------------------------------------------------------------------------
LINE_WIDTH = 130

ACCTNO_W = 12
NOTENO_W = 7
NAME_W = 31
TYPE_W = 5
STATUS_W = 7
BALANCE_W = 18
MTHARR_W = 7
MTHARR_GAP = 5
DATE_W = 8


def generate_islamic_hp_report(df, rdate, output_path):
    """Generate formatted report matching production output exactly."""
    if df.is_empty():
        print("No data to report")
        return

    output_path.parent.mkdir(parents=True, exist_ok=True)

    branches = df["BRANCH"].unique().to_list()

    def pad(line: str) -> str:
        return line[:LINE_WIDTH].ljust(LINE_WIDTH)

    with open(output_path, 'w') as f:
        page_num = 0

        for branch in branches:
            branch_df = df.filter(pl.col("BRANCH") == branch).sort(
                ["TOTBAL", "ICNO", "ACCTNO"], descending=[True, False, False]
            )

            page_num += 1

            if isinstance(branch, float) and branch.is_integer():
                branch_code = int(branch)
            else:
                branch_code = int(branch) if branch is not None else 0

            f.write(pad("1") + "\n")

            line1 = " PUBLIC ISLAMIC BANK BERHAD" + " " * 53 + f"{rdate}  PAGE NO : {page_num}"
            f.write(pad(line1) + "\n")

            line2 = (" TOP TEN LARGE ACCOUNTS FOR HPD (CONVENTIONAL & AITAB) AS AT "
                     + rdate)
            f.write(pad(line2) + "\n")

            f.write(pad(" REPORT ID: EIIHPTOP") + "\n")
            f.write(pad(f"0BRANCH CODE= {branch_code:03d}") + "\n")

            f.write(pad("0            NOTE                                 LOAN  BORROWER                  MONTH      ISSUE") + "\n")
            f.write(pad(" MNI NO      NO     NAME                          TYPE  STATUS        NET BALANCE PASS DUE   DATE") + "\n")
            f.write(pad(" " + "-" * 104) + "\n")

            branch_total = 0
            icnos = branch_df["ICNO"].unique().to_list()

            for icno in icnos:
                ic_df = branch_df.filter(pl.col("ICNO") == icno)
                ic_total = 0

                for row in ic_df.iter_rows(named=True):
                    acctno_raw = str(row.get('ACCTNO', '') or '')
                    acctno = acctno_raw.split('.')[0] if '.' in acctno_raw else acctno_raw
                    acctno = acctno.ljust(ACCTNO_W)

                    noteno_raw = str(row.get('NOTENO', '') or '')
                    noteno = noteno_raw.split('.')[0] if '.' in noteno_raw else noteno_raw
                    noteno = noteno.ljust(NOTENO_W)

                    custname = (str(row.get('CUSTNAME', '') or '')[:30]).ljust(NAME_W)

                    product_raw = str(row.get('PRODUCT', '') or '')
                    product = product_raw.split('.')[0] if '.' in product_raw else product_raw
                    product = product.ljust(TYPE_W)

                    borstat = str(row.get('BORSTAT', '') or '').ljust(STATUS_W)

                    balance_val = row.get('BALANCE', 0) or 0
                    balance = f"{balance_val:{BALANCE_W},.2f}"

                    mtharr_val = row.get('MTHARR', 0) or 0
                    mtharr = f"{int(mtharr_val):>{MTHARR_W}}" + " " * MTHARR_GAP

                    issdate = " " * DATE_W
                    issuedt_val = row.get('ISSUEDT')
                    if issuedt_val:
                        try:
                            if isinstance(issuedt_val, datetime):
                                issdate = issuedt_val.strftime("%d%b%y").upper().ljust(DATE_W)
                            elif isinstance(issuedt_val, (int, float)) and issuedt_val > 0:
                                sas_base = datetime(1960, 1, 1)
                                issdate = (sas_base + timedelta(days=int(issuedt_val))).strftime("%d%b%y").upper().ljust(DATE_W)
                        except Exception:
                            issdate = " " * DATE_W

                    detail_line = (
                        f" {acctno}{noteno}{custname}{product}{borstat}"
                        f"{balance}{mtharr}{issdate}"
                    )
                    f.write(pad(detail_line) + "\n")

                    ic_total += row.get('BALANCE', 0) or 0
                    branch_total += row.get('BALANCE', 0) or 0

                f.write(pad(" " * 65 + "-" * 16) + "\n")
                f.write(pad(" " * 58 + f"TOTAL:{ic_total:17,.2f}") + "\n")
                f.write(pad(" " * 65 + "=" * 16) + "\n")

            f.write(pad(" " * 65 + "-" * 16) + "\n")
            f.write(pad(" " * 51 + f"BRANCH TOTAL:{branch_total:17,.2f}") + "\n")
            f.write(pad(" " * 65 + "=" * 16) + "\n")


if __name__ == "__main__":
    eiihptop()
