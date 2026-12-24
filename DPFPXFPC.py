# =============================================================================
# CORE BANKING (LCR.FD / SA / CA / FCYCA)
# =============================================================================
def process_core_banking(rep_date):
    records = []
    default_bic = {'fd': '95311', 'sa': '95312', 'ca': '95313', 'fcyca': '96313'}

    for tbl in ('fd', 'sa', 'ca', 'fcyca'):
        name = f"{tbl}{rep_date['day']}.sas7bdat"
        fp = find_dated(PATHS['lcr'], name, rf'^{tbl}\d+\.sas7bdat$')   # never matches fdhold
        if not require(fp is not None, f"Banking file {name} not found in {PATHS['lcr']}"):
            continue
        df = read_sas_file(fp)
        warn_missing_columns(df, ['bnmcode', 'amount', 'curcode', 'custcd', 'acctno',
                                  'rem30d', 'remmth'], f'banking:{tbl}')

        for row in df.iter_rows(named=True):
            custcd = row.get('custcd')
            if custcd is None:
                custcd = row.get('custcdx')
            cust = cust_category(custcd)

            remmth = row.get('remmth')
            rem30d = row.get('rem30d')
            if rem30d is None:
                rem30d = remmth
            if rem30d is not None and remmth is not None and rem30d > 1 and remmth > 1:
                rem30d = remmth                                   # 15-2370

            bnm = row.get('bnmcode')
            bic = bnm[:5] if bnm else default_bic[tbl]

            records.append({
                'src': f'banking_{tbl}',
                'bic': bic,
                'bnmcode': f"{bic}{cust}020000Y",
                'cmmcode': f"{bic}{cust}{cmmfmt(remmth)}0000Y",
                'cur': row.get('curcode') or 'MYR',
                'amt': row.get('amount') or 0,
                'acctno': _key(row.get('acctno')),
                'custno': row.get('custno'),
                'custcd': custcd,
                'cust': cust,
                'rem30d': rem30d,
                'remmth': remmth,
                'ecp': '00',
                'product': row.get('product'),
                'billerind': row.get('billerind'),
                'pbmerch': row.get('pbmerch'),
                'intrate': row.get('intrate'),
                'oprrate': row.get('oprrate'),
                'source': row.get('source'),
                'dtsigned': sas_date_to_pydate(row.get('dtsigned')),
                'intplan': row.get('intplan'),
                'sme_tag': row.get('sme_tag'),
                'fdhold': row.get('fdhold'),
                'trx': row.get('trx'),
                'sign': '',
            })
    return records
