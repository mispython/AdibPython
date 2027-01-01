"""
EIMIR104 SAS to Python conversion
Processes NPL (Non-Performing Loan) reports with 17-bucket structure
Combines EIMIR103 NPL logic with EIMIR102 17-bucket format
Output: Text file matching CCDTXT2 format, appended to shared CCDTXT2.txt
"""

from pathlib import Path
from datetime import datetime, timedelta
import pyreadstat
import polars as pl
from typing import Dict, List
import numpy as np

# Setup paths
BASE_PATH = Path(".")
LOANTEMP_PATH = BASE_PATH / "/dwh/dwh_m/tempsource"
LKP_PATH = BASE_PATH / "/sasdata/rawdata/lookup"
OUTPUT_PATH = BASE_PATH / "/host_pq/mis/output/report/EIMIR/EIMIR104"
CCDTXT2_PATH = BASE_PATH / "/host_pq/mis/output/report/EIMIR"
OUTPUT_PATH.mkdir(parents=True, exist_ok=True)
CCDTXT2_PATH.mkdir(parents=True, exist_ok=True)

# ============================================================================
# 1. REPTDATE Processing (using datetime - 1 day)
# ============================================================================

def process_repdate() -> Dict[str, str]:
    """Process REPTDATE using current date minus 1 day"""
    repdate = datetime.now() - timedelta(days=1)
    
    return {
        'RDATE': repdate.strftime("%d%m%y"),  # DDMMYY8.
        'REPTYEAR': str(repdate.year),        # YEAR4.
        'REPTMON': f"{repdate.month:02d}",    # Z2.
        'REPTDAY': f"{repdate.day:02d}",      # Z2.
        'REPTDATE': repdate.strftime("%d/%m/%Y"),  # DD/MM/YYYY for display
        'REPTDATE_DISPLAY': repdate.strftime("%d/%m/%Y")  # For header
    }

# ============================================================================
# 2. Load and Process Data
# ============================================================================

def load_branch_data() -> pl.DataFrame:
    """Load branch header data from LKP_BRANCH flatfile"""
    branch_path = LKP_PATH / "LKP_BRANCH"
    
    if not branch_path.exists():
        print(f"   Warning: LKP_BRANCH not found at {branch_path}")
        return pl.DataFrame(schema={"BRANCH": pl.Int64, "BRHCODE": pl.Utf8})
    
    # Read fixed-width flatfile
    # Format: BRANCH (first 3 chars), BRHCODE (next 3 chars)
    branches = []
    with open(branch_path, 'r') as f:
        for line in f:
            if len(line.strip()) >= 6:
                branch_code = line[0:3].strip()
                brhcode = line[3:6].strip()
                if branch_code and brhcode:
                    try:
                        branches.append({
                            "BRANCH": int(branch_code),
                            "BRHCODE": brhcode
                        })
                    except ValueError:
                        continue
    
    df = pl.DataFrame(branches) if branches else pl.DataFrame(
        schema={"BRANCH": pl.Int64, "BRHCODE": pl.Utf8}
    )
    print(f"   Loaded {len(df)} branch records")
    return df

def load_loan_data() -> pl.DataFrame:
    """Load loan data from SAS .sas7bdat file using pyreadstat"""
    loan_path = LOANTEMP_PATH / "loantemp_iccd2.sas7bdat"
    
    if not loan_path.exists():
        raise FileNotFoundError(f"Could not find loantemp_iccd2.sas7bdat at {loan_path}")
    
    df_pd, meta = pyreadstat.read_sas7bdat(loan_path)
    df = pl.from_pandas(df_pd)
    print(f"   Loaded {len(df)} loan records")
    print(f"   Columns: {df.columns[:10]}...")
    
    # Ensure BRANCH is float64 for consistency
    if "BRANCH" in df.columns:
        df = df.with_columns(pl.col("BRANCH").cast(pl.Float64))
    
    return df

def extract_census9(census_value: float) -> str:
    """Extract 7th character from formatted census (8.2 format)"""
    if census_value is None or np.isnan(census_value):
        return ' '
    formatted = f"{census_value:8.2f}"  # 8.2 format with spaces
    return formatted[6] if len(formatted) >= 7 else ' '

def categorize_npl_loans_17bucket(loan_df: pl.DataFrame, hpd_list: List[str]) -> pl.DataFrame:
    """Categorize NPL loans for 17-bucket report (uses ARREAR instead of ARREAR2)"""
    
    # Filter: BALANCE > 0 AND BORSTAT != 'Z'
    filtered_df = loan_df.filter(
        (pl.col("BALANCE") > 0) & (pl.col("BORSTAT") != "Z")
    )
    
    # Add CENSUS9 column
    filtered_df = filtered_df.with_columns(
        pl.col("CENSUS").map_elements(extract_census9, return_dtype=pl.Utf8).alias("CENSUS9")
    )
    
    # Main filter: ARREAR > 3 OR BORSTAT in R/I/F OR CENSUS9 = '9' OR USER5 = 'N'
    npl_candidates = filtered_df.filter(
        (pl.col("ARREAR") > 3) |
        (pl.col("BORSTAT").is_in(["R", "I", "F"])) |
        (pl.col("CENSUS9") == "9") |
        (pl.col("USER5") == "N")
    )
    
    categorized_rows = []
    
    # Helper function for NPL categories (same as EIMIR103)
    def create_npl_category(df_condition, cat, type_name, product_list):
        # Additional filter: BORSTAT in R/I/F OR ARREAR > 3 OR USER5 = 'N'
        final_condition = df_condition & (
            pl.col("BORSTAT").is_in(["R", "I", "F"]) |
            (pl.col("ARREAR") > 3) |
            (pl.col("USER5") == "N")
        )
        
        cat_df = npl_candidates.filter(final_condition)
        if len(cat_df) > 0:
            return cat_df.with_columns([
                pl.lit(cat).alias("CAT"),
                pl.lit(type_name).alias("TYPE")
            ])
        return None
    
    # Category A: (HPD-C)
    cat_a = create_npl_category(
        pl.col("PRODUCT").is_in([380, 381, 700, 705, 720, 725]),
        "A", "(HPD-C)", [380, 381, 700, 705, 720, 725]
    )
    if cat_a is not None:
        categorized_rows.append(cat_a)
    
    # Category B: (HP 380/381)
    cat_b = create_npl_category(
        pl.col("PRODUCT").is_in([380, 381]),
        "B", "(HP 380/381)", [380, 381]
    )
    if cat_b is not None:
        categorized_rows.append(cat_b)
    
    # Category C: (AITAB)
    cat_c = create_npl_category(
        pl.col("PRODUCT").is_in([103, 104, 107, 108, 128, 130, 131, 132]),
        "C", "(AITAB)", [103, 104, 107, 108, 128, 130, 131, 132]
    )
    if cat_c is not None:
        categorized_rows.append(cat_c)
    
    # Category D: (-HPD-)
    hpd_numbers = [int(x.strip("'")) for x in hpd_list]
    cat_d = create_npl_category(
        pl.col("PRODUCT").is_in(hpd_numbers),
        "D", "(-HPD-)", hpd_numbers
    )
    if cat_d is not None:
        categorized_rows.append(cat_d)
    
    # Combine all categories
    if categorized_rows:
        return pl.concat(categorized_rows, how="vertical").sort(["BRANCH"])
    else:
        return pl.DataFrame(schema=filtered_df.schema)

# ============================================================================
# 3. Generate Text Report in CCDTXT2 Format
# ============================================================================

def generate_ccdtxt2_report(npl_df: pl.DataFrame, branch_df: pl.DataFrame, 
                            category_type: str, report_date: str, 
                            prog_id: str, output_file: Path):
    """Generate report in CCDTXT2 format with 17-bucket structure"""
    
    # Merge with branch data (left join so unmatched branches still appear)
    if branch_df.height > 0:
        merged_df = npl_df.join(branch_df, on="BRANCH", how="left")
    else:
        merged_df = npl_df.with_columns(pl.lit("").alias("BRHCODE"))
    
    # Group by BRANCH and ARREAR bucket
    bucket_data = merged_df.group_by(["BRANCH", "BRHCODE", "ARREAR"]).agg([
        pl.len().alias("NOACC"),
        pl.sum("BALANCE").alias("BALANCE")
    ]).sort(["BRANCH", "ARREAR"])
    
    # Create branch-level summary with 17 buckets
    branch_summaries = []
    for branch in sorted(merged_df["BRANCH"].unique()):
        branch_info = merged_df.filter(pl.col("BRANCH") == branch)
        brhcode_series = branch_info["BRHCODE"].drop_nulls()
        brhcode = brhcode_series.first() if len(brhcode_series) > 0 else str(branch)
        
        # Initialize buckets 1-17
        buckets = {i: {"count": 0, "amount": 0.0} for i in range(1, 18)}
        
        # Fill bucket data
        for row in bucket_data.filter(pl.col("BRANCH") == branch).iter_rows(named=True):
            bucket = int(row["ARREAR"])
            if 1 <= bucket <= 17:
                buckets[bucket]["count"] = row["NOACC"]
                buckets[bucket]["amount"] = row["BALANCE"] or 0.0
        
        # Calculate subtotals
        sub_ge3_count = sum(buckets[i]["count"] for i in range(4, 18))  # >= 3 months
        sub_ge3_amount = sum(buckets[i]["amount"] for i in range(4, 18))
        sub_ge6_count = sum(buckets[i]["count"] for i in range(7, 18))  # >= 6 months  
        sub_ge6_amount = sum(buckets[i]["amount"] for i in range(7, 18))
        total_count = sum(buckets[i]["count"] for i in range(1, 18))
        total_amount = sum(buckets[i]["amount"] for i in range(1, 18))
        
        branch_summaries.append({
            "BRANCH": branch,
            "BRHCODE": brhcode,
            "buckets": buckets,
            "sub_ge3_count": sub_ge3_count,
            "sub_ge3_amount": sub_ge3_amount,
            "sub_ge6_count": sub_ge6_count,
            "sub_ge6_amount": sub_ge6_amount,
            "total_count": total_count,
            "total_amount": total_amount
        })
    
    # Generate text output - append to existing CCDTXT2 file
    with open(output_file, 'a') as f:
        # Separator identifying this as EIMIR104 output
        f.write("\n" + "=" * 80 + "\n")
        f.write(f"Report Type: {prog_id}\n")
        f.write(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write("=" * 80 + "\n")
        
        # Header page
        _write_report_header(f, prog_id, category_type, report_date)
        
        # Detail lines
        for branch_sum in branch_summaries:
            _write_branch_detail(f, branch_sum)
        
        # Grand totals
        _write_grand_totals(f, branch_summaries)
        
        f.write("\n" + "=" * 80 + "\n")
        f.write("\f")  # Form feed for new page

def _write_report_header(f, prog_id: str, category_type: str, report_date: str):
    """Write CCDTXT2 format header"""
    # Line 1: Program ID and title
    title_line = f"1PROGRAM-ID : {prog_id:<20} P U B L I C   I S L A M I C   B A N K   B E R H A D"
    f.write(f"{title_line:<120}PAGE NO.: 1\n")
    
    # Line 2: Report title and date
    report_title = f"OUTSTANDING LOANS IN ARREARS ({category_type})"
    date_part = report_date
    padding = max(0, 60 - len(report_title))
    f.write(f"{' ' * padding}{report_title}{' ' * 10}{date_part}\n")
    
    # Line 3: Bucket headers - Line 1
    header_line1 = ("0BRH    NO          < 1 MTH      NO     1 TO < 2 MTH      NO     2 TO < 3 MTH       "
                    "NO      3 TO < 4 MTH       NO      4 TO < 5 MTH")
    f.write(f"{header_line1}\n")
    
    # Line 4: Bucket headers - Line 2
    header_line2 = ("        NO     5 TO < 6 MTH      NO     6 TO < 7 MTH      NO     7 TO < 8 MTH       "
                    "NO      8 TO < 9 MTH       NO     9 TO < 12 MTH")
    f.write(f"{header_line2}\n")
    
    # Line 5: Bucket headers - Line 3
    header_line3 = ("        NO   12 TO < 18 MTH      NO   18 TO < 24 MTH      NO   24 TO < 36 MTH       "
                    "NO          > 36 MTH       NO   SUBTOTAL >=3MTH")
    f.write(f"{header_line3}\n")
    
    # Line 6: Bucket headers - Line 4
    header_line4 = ("                                                                                    "
                    "NO   SUBTOTAL >=6MTH       NO             TOTAL")
    f.write(f"{header_line4}\n")
    
    # Line 7: Separator
    f.write(" " + "-" * 98 + "\n")

def _write_branch_detail(f, branch_sum: Dict):
    """Write branch detail lines in CCDTXT2 format"""
    b = branch_sum["buckets"]
    
    def fmt_num(n):
        return f"{n:>7}"
    
    def fmt_amt(a):
        return f"{a:>12,.2f}"
    
    # Line 1: Branch code + buckets 1-5
    line1 = (f" {branch_sum['BRANCH']:>3}   {fmt_num(b[1]['count'])}  {fmt_amt(b[1]['amount'])}   "
             f"{fmt_num(b[2]['count'])}  {fmt_amt(b[2]['amount'])}   "
             f"{fmt_num(b[3]['count'])}  {fmt_amt(b[3]['amount'])}    "
             f"{fmt_num(b[4]['count'])}  {fmt_amt(b[4]['amount'])}        "
             f"{fmt_num(b[5]['count'])}  {fmt_amt(b[5]['amount'])}")
    f.write(f"{line1}\n")
    
    # Line 2: BRHCODE + buckets 6-10
    line2 = (f" {str(branch_sum['BRHCODE']):<3}   {fmt_num(b[6]['count'])}  {fmt_amt(b[6]['amount'])}   "
             f"{fmt_num(b[7]['count'])}  {fmt_amt(b[7]['amount'])}   "
             f"{fmt_num(b[8]['count'])}  {fmt_amt(b[8]['amount'])}    "
             f"{fmt_num(b[9]['count'])}  {fmt_amt(b[9]['amount'])}        "
             f"{fmt_num(b[10]['count'])}  {fmt_amt(b[10]['amount'])}")
    f.write(f"{line2}\n")
    
    # Line 3: Empty BRH + buckets 11-15
    line3 = (f"            {fmt_num(b[11]['count'])}  {fmt_amt(b[11]['amount'])}   "
             f"{fmt_num(b[12]['count'])}  {fmt_amt(b[12]['amount'])}   "
             f"{fmt_num(b[13]['count'])}  {fmt_amt(b[13]['amount'])}    "
             f"{fmt_num(b[14]['count'])}  {fmt_amt(b[14]['amount'])}        "
             f"{fmt_num(b[15]['count'])}  {fmt_amt(b[15]['amount'])}")
    f.write(f"{line3}\n")
    
    # Line 4: Buckets 16-17 + subtotals
    line4 = (f"                                                                                   "
             f"{fmt_num(b[16]['count'])}  {fmt_amt(b[16]['amount'])}   "
             f"{fmt_num(b[17]['count'])}  {fmt_amt(b[17]['amount'])}")
    f.write(f"{line4}\n")
    
    # Line 5: Subtotals continued + total
    line5 = (f"                                                                                  "
             f"{fmt_num(branch_sum['sub_ge3_count'])}  {fmt_amt(branch_sum['sub_ge3_amount'])}   "
             f"{fmt_num(branch_sum['sub_ge6_count'])}  {fmt_amt(branch_sum['sub_ge6_amount'])}       "
             f"{fmt_num(branch_sum['total_count'])}  {fmt_amt(branch_sum['total_amount'])}")
    f.write(f"{line5}\n")

def _write_grand_totals(f, branch_summaries: List[Dict]):
    """Write grand totals in CCDTXT2 format"""
    tot_buckets = {i: {"count": 0, "amount": 0.0} for i in range(1, 18)}
    total_sub_ge3_count = 0
    total_sub_ge3_amount = 0.0
    total_sub_ge6_count = 0
    total_sub_ge6_amount = 0.0
    total_all_count = 0
    total_all_amount = 0.0
    
    for branch_sum in branch_summaries:
        for i in range(1, 18):
            tot_buckets[i]["count"] += branch_sum["buckets"][i]["count"]
            tot_buckets[i]["amount"] += branch_sum["buckets"][i]["amount"]
        total_sub_ge3_count += branch_sum["sub_ge3_count"]
        total_sub_ge3_amount += branch_sum["sub_ge3_amount"]
        total_sub_ge6_count += branch_sum["sub_ge6_count"]
        total_sub_ge6_amount += branch_sum["sub_ge6_amount"]
        total_all_count += branch_sum["total_count"]
        total_all_amount += branch_sum["total_amount"]
    
    # Separator line
    f.write(" " + "-" * 98 + "\n")
    
    grand_sum = {
        "BRANCH": "",
        "BRHCODE": "",
        "buckets": tot_buckets,
        "sub_ge3_count": total_sub_ge3_count,
        "sub_ge3_amount": total_sub_ge3_amount,
        "sub_ge6_count": total_sub_ge6_count,
        "sub_ge6_amount": total_sub_ge6_amount,
        "total_count": total_all_count,
        "total_amount": total_all_amount
    }
    
    _write_branch_detail(f, grand_sum)

# ============================================================================
# 4. Main Execution
# ============================================================================

def main():
    """Main execution function"""
    print("=" * 60)
    print("EIMIR104 SAS to Python Conversion - 17-Bucket NPL Report")
    print("CCDTXT2 Format Output (appended to shared CCDTXT2.txt)")
    print("=" * 60)
    
    # HPD list (would come from macro variable &HPD)
    HPD_LIST = ["110", "115", "700", "705"]
    
    # 1. Process REPTDATE (current date - 1 day)
    print("\n1. Processing REPTDATE...")
    variables = process_repdate()
    print(f"   Report Date: {variables['RDATE']}")
    
    # 2. Load loan data from SAS file
    print("\n2. Loading loan data from loantemp_iccd2.sas7bdat...")
    try:
        loan_df = load_loan_data()
    except Exception as e:
        print(f"   Error reading SAS file: {e}")
        return
    
    # 3. Load branch data from flatfile
    print("\n3. Loading branch data from LKP_BRANCH...")
    branch_df = load_branch_data()
    
    # 4. Categorize NPL loans
    print("\n4. Categorizing NPL loans (17-bucket)...")
    npl_categorized = categorize_npl_loans_17bucket(loan_df, HPD_LIST)
    print(f"   NPL candidates: {len(npl_categorized)}")
    
    if len(npl_categorized) == 0:
        print("   No NPL loans found. Exiting.")
        return
    
    # 5. Generate CCDTXT2 report - append to shared CCDTXT2.txt
    print("\n5. Generating CCDTXT2 report and appending to shared CCDTXT2.txt...")
    ccdtxt2_output = CCDTXT2_PATH / "CCDTXT2.txt"
    
    for cat in sorted(npl_categorized["CAT"].unique().to_list()):
        cat_data = npl_categorized.filter(pl.col("CAT") == cat)
        type_series = cat_data["TYPE"].drop_nulls()
        cat_type = type_series.first() if len(type_series) > 0 else ""
        
        print(f"   Appending {cat_type} report to CCDTXT2.txt...")
        generate_ccdtxt2_report(
            npl_df=cat_data,
            branch_df=branch_df,
            category_type=cat_type,
            report_date=variables['REPTDATE_DISPLAY'],
            prog_id=f"EIMAR104-{cat}",
            output_file=ccdtxt2_output
        )
    
    print(f"   ✓ Report appended to: {ccdtxt2_output}")
    
    # 6. Also save individual category reports in EIMIR104 output for reference
    print("\n6. Saving individual category reports for reference...")
    for cat in sorted(npl_categorized["CAT"].unique().to_list()):
        cat_data = npl_categorized.filter(pl.col("CAT") == cat)
        type_series = cat_data["TYPE"].drop_nulls()
        cat_type = type_series.first() if len(type_series) > 0 else ""
        
        output_file = OUTPUT_PATH / f"EIMIR104_{cat}_CCDTXT2.txt"
        if output_file.exists():
            output_file.unlink()
        
        generate_ccdtxt2_report(
            npl_df=cat_data,
            branch_df=branch_df,
            category_type=cat_type,
            report_date=variables['REPTDATE_DISPLAY'],
            prog_id=f"EIMAR104-{cat}",
            output_file=output_file
        )
        print(f"   ✓ Reference report saved: {output_file}")
    
    # 7. Save supporting data files
    print("\n7. Saving supporting data files...")
    if branch_df.height > 0:
        merged_npl = npl_categorized.join(branch_df, on="BRANCH", how="left")
    else:
        merged_npl = npl_categorized.with_columns(pl.lit("").alias("BRHCODE"))
    merged_npl.write_parquet(OUTPUT_PATH / "NPL_17BUCKET_CATEGORIZED.parquet")
    
    variables_df = pl.DataFrame([variables])
    variables_df.write_parquet(OUTPUT_PATH / "EIMIR104_VARIABLES.parquet")
    
    print("\n" + "=" * 60)
    print("CONVERSION COMPLETE")
    print("=" * 60)
    print(f"Total loans processed: {len(loan_df)}")
    print(f"NPL accounts identified: {len(npl_categorized)}")
    print(f"Categories: {npl_categorized['CAT'].n_unique()}")
    print(f"Output appended to: {ccdtxt2_output}")
    print(f"Reference reports saved to: {OUTPUT_PATH}")

# ============================================================================
# 5. Run the conversion
# ============================================================================

if __name__ == "__main__":
    main()



error:

*****************************************************
* Job:      EIMIR104                                *
* Location: /sas/pythonITD/mis/Job                  *
*                                                   *
* Modified: Thursday, October 22, 2026, 05:10:51 PM *
*****************************************************
Program start : 2027/01/01 17:28:09

1	"""
2	from pathlib import Path
3	from datetime import datetime, timedelta
4	import pyreadstat
5	import polars as pl
6	from typing import Dict, List
7	import numpy as np
8	BASE_PATH = Path(".")
9	LOANTEMP_PATH = BASE_PATH / "/dwh/dwh_m/tempsource"
10	LKP_PATH = BASE_PATH / "/sasdata/rawdata/lookup"
11	OUTPUT_PATH = BASE_PATH / "/host_pq/mis/output/report/EIMIR/EIMIR104"
12	CCDTXT2_PATH = BASE_PATH / "/host_pq/mis/output/report/EIMIR"
13	OUTPUT_PATH.mkdir(parents=True, exist_ok=True)
14	CCDTXT2_PATH.mkdir(parents=True, exist_ok=True)
15	def process_repdate() -> Dict[str, str]:
16	def load_branch_data() -> pl.DataFrame:
17	def load_loan_data() -> pl.DataFrame:
18	def extract_census9(census_value: float) -> str:
19	def categorize_npl_loans_17bucket(loan_df: pl.DataFrame, hpd_list: List[str]) -> pl.DataFrame:
20	def generate_ccdtxt2_report(npl_df: pl.DataFrame, branch_df: pl.DataFrame,
21	                            category_type: str, report_date: str,
22	                            prog_id: str, output_file: Path):
23	def _write_report_header(f, prog_id: str, category_type: str, report_date: str):
24	def _write_branch_detail(f, branch_sum: Dict):
25	def _write_grand_totals(f, branch_summaries: List[Dict]):
26	def main():
27	if __name__ == "__main__":
28	    main()
29	    print("=" * 60)
============================================================
30	    print("EIMIR104 SAS to Python Conversion - 17-Bucket NPL Report")
EIMIR104 SAS to Python Conversion - 17-Bucket NPL Report
31	    print("CCDTXT2 Format Output (appended to shared CCDTXT2.txt)")
CCDTXT2 Format Output (appended to shared CCDTXT2.txt)
32	    print("=" * 60)
============================================================
33	    HPD_LIST = ["110", "115", "700", "705"]
34	    print("\n1. Processing REPTDATE...")

1. Processing REPTDATE...
35	    variables = process_repdate()
36	    repdate = datetime.now() - timedelta(days=1)
37	        'RDATE': repdate.strftime("%d%m%y"),  # DDMMYY8.
38	        'REPTYEAR': str(repdate.year),        # YEAR4.
39	        'REPTMON': f"{repdate.month:02d}",    # Z2.
40	        'REPTDAY': f"{repdate.day:02d}",      # Z2.
41	        'REPTDATE': repdate.strftime("%d/%m/%Y"),  # DD/MM/YYYY for display
42	        'REPTDATE_DISPLAY': repdate.strftime("%d/%m/%Y")  # For header
43	    return {
44	    print(f"   Report Date: {variables['RDATE']}")
   Report Date: 311226
45	    print("\n2. Loading loan data from loantemp_iccd2.sas7bdat...")

2. Loading loan data from loantemp_iccd2.sas7bdat...
46	    try:
47	        loan_df = load_loan_data()
48	    loan_path = LOANTEMP_PATH / "loantemp_iccd2.sas7bdat"
49	    if not loan_path.exists():
50	    df_pd, meta = pyreadstat.read_sas7bdat(loan_path)
51	    df = pl.from_pandas(df_pd)
52	    print(f"   Loaded {len(df)} loan records")
   Loaded 641860 loan records
53	    print(f"   Columns: {df.columns[:10]}...")
   Columns: ['ACCTNO', 'NAME', 'NOTENO', 'CURBAL', 'COLLDESC', 'CENSUS', 'ORGBAL', 'FEEDUE', 'LOANSTAT', 'BORSTAT']...
54	    if "BRANCH" in df.columns:
55	        df = df.with_columns(pl.col("BRANCH").cast(pl.Float64))
56	    return df
57	    print("\n3. Loading branch data from LKP_BRANCH...")

3. Loading branch data from LKP_BRANCH...
58	    branch_df = load_branch_data()
59	    branch_path = LKP_PATH / "LKP_BRANCH"
60	    if not branch_path.exists():
61	    branches = []
62	    with open(branch_path, 'r') as f:
63	        for line in f:
64	            if len(line.strip()) >= 6:
65	                branch_code = line[0:3].strip()
66	                brhcode = line[3:6].strip()
67	                if branch_code and brhcode:
68	                    try:
69	                        branches.append({
70	                            "BRANCH": int(branch_code),
71	                    except ValueError:
72	                        continue
73	    df = pl.DataFrame(branches) if branches else pl.DataFrame(
74	        schema={"BRANCH": pl.Int64, "BRHCODE": pl.Utf8}
75	    print(f"   Loaded {len(df)} branch records")
   Loaded 0 branch records
76	    return df
77	    print("\n4. Categorizing NPL loans (17-bucket)...")

4. Categorizing NPL loans (17-bucket)...
78	    npl_categorized = categorize_npl_loans_17bucket(loan_df, HPD_LIST)
79	    filtered_df = loan_df.filter(
80	        (pl.col("BALANCE") > 0) & (pl.col("BORSTAT") != "Z")
81	    filtered_df = filtered_df.with_columns(
82	        pl.col("CENSUS").map_elements(extract_census9, return_dtype=pl.Utf8).alias("CENSUS9")
83	    if census_value is None or np.isnan(census_value):
84	    formatted = f"{census_value:8.2f}"  # 8.2 format with spaces
85	    return formatted[6] if len(formatted) >= 7 else ' '
86	    npl_candidates = filtered_df.filter(
87	        (pl.col("ARREAR") > 3) |
88	        (pl.col("BORSTAT").is_in(["R", "I", "F"])) |
89	        (pl.col("CENSUS9") == "9") |
90	        (pl.col("USER5") == "N")
91	    categorized_rows = []
92	    def create_npl_category(df_condition, cat, type_name, product_list):
93	    cat_a = create_npl_category(
94	        pl.col("PRODUCT").is_in([380, 381, 700, 705, 720, 725]),
95	        "A", "(HPD-C)", [380, 381, 700, 705, 720, 725]
96	        final_condition = df_condition & (
97	            pl.col("BORSTAT").is_in(["R", "I", "F"]) |
98	            (pl.col("ARREAR") > 3) |
99	            (pl.col("USER5") == "N")
100	        cat_df = npl_candidates.filter(final_condition)
101	        if len(cat_df) > 0:
102	        return None
103	    if cat_a is not None:
104	    cat_b = create_npl_category(
105	        pl.col("PRODUCT").is_in([380, 381]),
106	        "B", "(HP 380/381)", [380, 381]
107	    if cat_b is not None:
108	    cat_c = create_npl_category(
109	        pl.col("PRODUCT").is_in([103, 104, 107, 108, 128, 130, 131, 132]),
110	        "C", "(AITAB)", [103, 104, 107, 108, 128, 130, 131, 132]
111	            return cat_df.with_columns([
112	                pl.lit(cat).alias("CAT"),
113	                pl.lit(type_name).alias("TYPE")
114	    if cat_c is not None:
115	        categorized_rows.append(cat_c)
116	    hpd_numbers = [int(x.strip("'")) for x in hpd_list]
117	    cat_d = create_npl_category(
118	        pl.col("PRODUCT").is_in(hpd_numbers),
119	        "D", "(-HPD-)", hpd_numbers
120	    if cat_d is not None:
121	        categorized_rows.append(cat_d)
122	    if categorized_rows:
123	        return pl.concat(categorized_rows, how="vertical").sort(["BRANCH"])
124	    print(f"   NPL candidates: {len(npl_categorized)}")
   NPL candidates: 2162
125	    if len(npl_categorized) == 0:
126	    print("\n5. Generating CCDTXT2 report and appending to shared CCDTXT2.txt...")

5. Generating CCDTXT2 report and appending to shared CCDTXT2.txt...
127	    ccdtxt2_output = CCDTXT2_PATH / "CCDTXT2.txt"
128	    for cat in sorted(npl_categorized["CAT"].unique().to_list()):
129	        cat_data = npl_categorized.filter(pl.col("CAT") == cat)
130	        type_series = cat_data["TYPE"].drop_nulls()
131	        cat_type = type_series.first() if len(type_series) > 0 else ""
Traceback (most recent call last):
  File "/sas/pythonITD/mis/Job/EIMIR104.py", line 486, in <module>
    main()
  File "/sas/pythonITD/mis/Job/EIMIR104.py", line 426, in main
    cat_type = type_series.first() if len(type_series) > 0 else ""
AttributeError: 'Series' object has no attribute 'first'

Total time elapsed : 00:00:24
Program end : 2027/01/01 17:28:34

