Report Date: 211226 (21-12-26)
DPDATE: 211226 EQDATE: 211226
Traceback (most recent call last):
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDDCIA_new.py", line 154, in <module>
    strip_lead_zeros_num("INVCURRAC"),
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDDCIA_new.py", line 139, in strip_lead_zeros_num
    cleaned = pl.col(col).str.replace_all(" ", "").str.lstrip("0")    # was strip_chars("0")
AttributeError: 'ExprStringNameSpace' object has no attribute 'lstrip'
