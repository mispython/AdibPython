Report Date: 201226 (20-12-26)
DPDATE: 201226 EQDATE: 201226
DPST records: 91955
EQTN records: 284
DCID records after merge: 142
Reading reference files...
Reference data records: 5300358
Final records: 142
Column order (33): ['TICKETNO', 'CUSTNAME', 'NEWIC', 'SALESID', 'CUSTCODE', 'INVCURRAC', 'ALTCURRAC', 'ACCINT', 'ROLLOVER', 'CONVERTIND', 'DEALERID', 'MANAGERID', 'CUSTICKETNO', 'BRANCH', 'PRODUCT', 'INVCURR', 'ALTCURR', 'INVAMT', 'ALTAMT', 'TENOR', 'STRIKERT', 'SPOTRT', 'DCIRT', 'MMRT', 'PREMREC', 'PREMPAID', 'UNWINDCOST', 'NEWDEAL', 'TRADEDT', 'STARTDT', 'FIXINGDT', 'MATDT', 'STATUSIND']
Using SAS Config named: default
SAS Connection established. Subprocess id is 1623620

/sas/python/virt_edw_dev/lib64/python3.9/site-packages/saspy/sasiostdio.py:1118: UserWarning: Noticed 'ERROR:' in LOG, you ought to take a look and see if there was a problem
  warnings.warn("Noticed 'ERROR:' in LOG, you ought to take a look and see if there was a problem")
⚠ LOG: 
114  ods listing close;ods html5 (id=saspy_internal) file=stdout options(bitmap_mode='inline') device=svg style=HTMLBlue; ods
114! graphics on / outputfmt=png;
NOTE: Writing HTML5(SASPY_INTERNAL) Body file: STDOUT
115  
116  
117                  LIBNAME DCI '/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/20th';
NOTE: Libref DCI was successfully assigned as follows: 
      Engine:        V9 
      Physical Name: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/20th
118                  DATA DCI.DCID261220;
119                          ATTRIB
120          TICKETNO LENGTH=$7
121          CUSTNAME LENGTH=$26
122          NEWIC LENGTH=$20
123          SALESID LENGTH=$8
124          CUSTCODE
125          INVCURRAC
126          ALTCURRAC
127          ACCINT
128          ROLLOVER LENGTH=$1
129          CONVERTIND LENGTH=$1
130          DEALERID LENGTH=$8
131          MANAGERID LENGTH=$8
132          CUSTICKETNO LENGTH=$15
133          BRANCH LENGTH=$5
134          PRODUCT LENGTH=$10
135          INVCURR LENGTH=$3
136          ALTCURR LENGTH=$3
137          INVAMT
138          ALTAMT
139          TENOR
140          STRIKERT
141          SPOTRT
142          DCIRT
143          MMRT
144          PREMREC
145          PREMPAID
146          UNWINDCOST
147          NEWDEAL LENGTH=$1
148          TRADEDT
149          STARTDT
150          FIXINGDT
151          MATDT
152          STATUSIND LENGTH=$2;
ERROR: Variable CUSTCODE has been defined as both character and numeric.
ERROR: Variable INVCURRAC has been defined as both character and numeric.
ERROR: Variable ALTCURRAC has been defined as both character and numeric.
ERROR: Variable ACCINT has been defined as both character and numeric.
ERROR: Variable INVAMT has been defined as both character and numeric.
ERROR: Variable ALTAMT has been defined as both character and numeric.
ERROR: Variable TENOR has been defined as both character and numeric.
ERROR: Variable STRIKERT has been defined as both character and numeric.
ERROR: Variable SPOTRT has been defined as both character and numeric.
ERROR: Variable DCIRT has been defined as both character and numeric.
ERROR: Variable MMRT has been defined as both character and numeric.
ERROR: Variable PREMREC has been defined as both character and numeric.
ERROR: Variable PREMPAID has been defined as both character and numeric.
ERROR: Variable UNWINDCOST has been defined as both character and numeric.
ERROR: Variable TRADEDT has been defined as both character and numeric.
ERROR: Variable STARTDT has been defined as both character and numeric.
ERROR: Variable FIXINGDT has been defined as both character and numeric.
ERROR: Variable MATDT has been defined as both character and numeric.
153                      SET work_dcid261220;
154                  RUN;
NOTE: The SAS System stopped processing this step because of errors.
WARNING: The data set DCI.DCID261220 may be incomplete.  When this step was stopped there were 0 observations and 33 variables.
NOTE: DATA statement used (Total process time):
      real time           0.00 seconds
      cpu time            0.01 seconds
      
155  
156  
157  ods html5 (id=saspy_internal) close;ods listing;

⚠ LOG: 
159  ods listing close;ods html5 (id=saspy_internal) file=stdout options(bitmap_mode='inline') device=svg style=HTMLBlue; ods
159! graphics on / outputfmt=png;
NOTE: Writing HTML5(SASPY_INTERNAL) Body file: STDOUT
160  
161  
162                  LIBNAME TEMP '/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/temp';
NOTE: Libref TEMP was successfully assigned as follows: 
      Engine:        V9 
      Physical Name: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/temp
163                  DATA TEMP.DCID261220;
164                          ATTRIB
165          TICKETNO LENGTH=$7
166          CUSTNAME LENGTH=$26
167          NEWIC LENGTH=$20
168          SALESID LENGTH=$8
169          CUSTCODE
170          INVCURRAC
171          ALTCURRAC
172          ACCINT
173          ROLLOVER LENGTH=$1
174          CONVERTIND LENGTH=$1
175          DEALERID LENGTH=$8
176          MANAGERID LENGTH=$8
177          CUSTICKETNO LENGTH=$15
178          BRANCH LENGTH=$5
179          PRODUCT LENGTH=$10
180          INVCURR LENGTH=$3
181          ALTCURR LENGTH=$3
182          INVAMT
183          ALTAMT
184          TENOR
185          STRIKERT
186          SPOTRT
187          DCIRT
188          MMRT
189          PREMREC
190          PREMPAID
191          UNWINDCOST
192          NEWDEAL LENGTH=$1
193          TRADEDT
194          STARTDT
195          FIXINGDT
196          MATDT
197          STATUSIND LENGTH=$2;
ERROR: Variable CUSTCODE has been defined as both character and numeric.
ERROR: Variable INVCURRAC has been defined as both character and numeric.
ERROR: Variable ALTCURRAC has been defined as both character and numeric.
ERROR: Variable ACCINT has been defined as both character and numeric.
ERROR: Variable INVAMT has been defined as both character and numeric.
ERROR: Variable ALTAMT has been defined as both character and numeric.
ERROR: Variable TENOR has been defined as both character and numeric.
ERROR: Variable STRIKERT has been defined as both character and numeric.
ERROR: Variable SPOTRT has been defined as both character and numeric.
ERROR: Variable DCIRT has been defined as both character and numeric.
ERROR: Variable MMRT has been defined as both character and numeric.
ERROR: Variable PREMREC has been defined as both character and numeric.
ERROR: Variable PREMPAID has been defined as both character and numeric.
ERROR: Variable UNWINDCOST has been defined as both character and numeric.
ERROR: Variable TRADEDT has been defined as both character and numeric.
ERROR: Variable STARTDT has been defined as both character and numeric.
ERROR: Variable FIXINGDT has been defined as both character and numeric.
ERROR: Variable MATDT has been defined as both character and numeric.
198                      SET work_dcid261220;
199                  RUN;
NOTE: The SAS System stopped processing this step because of errors.
WARNING: The data set TEMP.DCID261220 may be incomplete.  When this step was stopped there were 0 observations and 33 variables.
WARNING: Data set TEMP.DCID261220 was not replaced because this step was stopped.
NOTE: DATA statement used (Total process time):
      real time           0.00 seconds
      cpu time            0.00 seconds
      
200  
201  
202  ods html5 (id=saspy_internal) close;ods listing;

SAS Connection terminated. Subprocess id was 1623620

✅ Processing completed successfully!
