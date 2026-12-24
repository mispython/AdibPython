  [DEBUG] CRA_EQ columns: ['DEALTYPE', 'TICKETNO', 'INVCURR', 'FACE_VALUE_ORI_STRUC', 'FACE_VALUE_ORI_FUND', 'FACE_VALUE_REDEEM_STRUC', 'FACE_VALUE_REDEEM_FUND', 'FACE_VALUE_FINAL_STRUC', 'FACE_VALUE_FINAL_FUND', 'SPOTRATE', 'FACE_VALUE_FINAL_STRUC_MYR', 'FACE_VALUE_FINAL_FUND_MYR', 'REC_PAY_TYPE_STRUC', 'REC_PAY_TYPE_FUND', 'INDEX_RATE_TYPE_STRUC', 'BENCHMARK_RATE_TYPE_STRUC', 'INDEX_RATE_TYPE_FUND', 'REC_RATE_STRUC', 'PAY_RATE_STRUC', 'REC_RATE_FUND', 'DCIRT', 'INT_PAY_STRUC', 'INT_REC_STRUC', 'ACCINT', 'INT_REC_FUND', 'MTM_GAIN_AMT', 'MTM_LOSS_AMT', 'UPFRONT_FEE_STRUC', 'UPFRONT_FEE_FUND', 'TRANSFER_PRICE_AMT', 'PENALTY_FEE', 'TRADE_DT', 'STARTDT', 'BUSDATE', 'NXT_COUPON_DT_STRUC', 'NXT_COUPON_DT_FUND', 'MATDT', 'TENOR', 'REMAIN_MAT_TENURE_DAY', 'REMAIN_MAT_TENURE_MTH', 'REMAIN_MAT_TENURE_GRP', 'PRICE_TENURE_DAY', 'PRICE_TENURE_MTH', 'PRICE_TENURE_GRP', 'ENTITY', 'PCC', 'CUSTNO', 'CUSTNAME', 'CUSTID', 'CUSTFISS', 'CUSTGRP', 'CUSTLOC', 'CUSTRESC', 'CUSTPRTC', 'DEAL_FOLDER']
315	            if 'CUSTFISS' in cra_eq.columns:
316	                print("  [DEBUG] CUSTFISS dtype/sample:", cra_eq['CUSTFISS'].dtype,
317	                      cra_eq['CUSTFISS'].head(11).to_list())
  [DEBUG] CUSTFISS dtype/sample: String ['02', '02', '02', '02', '02', '02', '02', '02', '02', '02', '84']
318	            if 'STARTDT' in cra_eq.columns:
319	                print("  [DEBUG] STARTDT dtype/sample:", cra_eq['STARTDT'].dtype,
320	                      cra_eq['STARTDT'].head(11).to_list())
  [DEBUG] STARTDT dtype/sample: Float64 [23959.0, 24336.0, 24178.0, 24246.0, 24310.0, 24448.0, 24134.0, 23911.0, 24373.0, 24442.0, 24066.0]
321	            if 'MATDT' in cra_eq.columns:
322	                print("  [DEBUG] MATDT dtype/sample:", cra_eq['MATDT'].dtype,
323	                      cra_eq['MATDT'].head(11).to_list())
  [DEBUG] MATDT dtype/sample: Float64 [25785.0, 24520.0, 25639.0, 25707.0, 25737.0, 25850.0, 25231.0, 25737.0, 24554.0, 25680.0, 25892.0]
324	            if 'INVCURR' in cra_eq.columns:
325	                print("  [DEBUG] INVCURR sample:", cra_eq['INVCURR'].head(11).to_list())
  [DEBUG] INVCURR sample: ['MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'USD']
