now im comparing between final output (uat) and the one stored in temp

 The COMPARE Procedure                                                        
                                      Comparison of A1.DCID261220_UAT with A1.DCID261221_TEMP                                       
                                                           (Method=EXACT)                                                           
                                                                                                                                    
                                                         Data Set Summary                                                           
                                                                                                                                    
                                Dataset                      Created          Modified  NVar    NObs                                
                                                                                                                                    
                                A1.DCID261220_UAT   22DEC26:14:21:48  22DEC26:14:21:48    33     142                                
                                A1.DCID261221_TEMP  22DEC26:11:45:06  22DEC26:11:45:06    33     141                                
                                                                                                                                    
                                                                                                                                    
                                                         Variables Summary                                                          
                                                                                                                                    
                                         Number of Variables in Common: 33.                                                         
                                         Number of Variables with Conflicting Types: 2.                                             
                                         Number of Variables with Differing Attributes: 25.                                         


                                                                                                                                    
                                                                                                                                    
                                         Listing of Common Variables with Conflicting Types                                         
                                                                                                                                    
                                            Variable   Dataset             Type  Length                                             
                                                                                                                                    
                                            INVCURRAC  A1.DCID261220_UAT   Num        8                                             
                                                       A1.DCID261221_TEMP  Char      11                                             
                                            ALTCURRAC  A1.DCID261220_UAT   Num        8                                             
                                                       A1.DCID261221_TEMP  Char      11                                             
                                                                                                                                    
                                                                                                                                    
                                       Listing of Common Variables with Differing Attributes                                        
                                                                                                                                    
                                       Variable     Dataset             Type  Length  Format                                        
                                                                                                                                    
                                       TICKETNO     A1.DCID261220_UAT   Char       6                                                
                                                    A1.DCID261221_TEMP  Char       7                                                
                                       CUSTNAME     A1.DCID261220_UAT   Char      24                                                
                                                    A1.DCID261221_TEMP  Char      26                                                
                                       NEWIC        A1.DCID261220_UAT   Char      12                                                
                                                    A1.DCID261221_TEMP  Char      20                                                
                                       SALESID      A1.DCID261220_UAT   Char       5                                                
                                                    A1.DCID261221_TEMP  Char       8                                                
                                       CUSTCODE     A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       ACCINT       A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  20.6                                          
                                       DEALERID     A1.DCID261220_UAT   Char       7                                                
                                                    A1.DCID261221_TEMP  Char       8                                                
                                       MANAGERID    A1.DCID261220_UAT   Char       7                                                
                                                    A1.DCID261221_TEMP  Char       8                                                
                                       CUSTICKETNO  A1.DCID261220_UAT   Char      13                                                
                                                    A1.DCID261221_TEMP  Char      15                                                
                                       BRANCH       A1.DCID261220_UAT   Char       3                                                
                                                    A1.DCID261221_TEMP  Char       5                                                
                                       PRODUCT      A1.DCID261220_UAT   Char       3                                                
                                                    A1.DCID261221_TEMP  Char      10                                                


                                                       The COMPARE Procedure                                                        
                                      Comparison of A1.DCID261220_UAT with A1.DCID261221_TEMP                                       
                                                           (Method=EXACT)                                                           
                                                                                                                                    
                                       Listing of Common Variables with Differing Attributes                                        
                                                                                                                                    
                                       Variable     Dataset             Type  Length  Format                                        
                                                                                                                                    
                                       INVAMT       A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       ALTAMT       A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       TENOR        A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       STRIKERT     A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       SPOTRT       A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       DCIRT        A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       MMRT         A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       PREMREC      A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       PREMPAID     A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       UNWINDCOST   A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       TRADEDT      A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       STARTDT      A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       FIXINGDT     A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       
                                       MATDT        A1.DCID261220_UAT   Num        8                                                
                                                    A1.DCID261221_TEMP  Num        8  BEST12.                                       


                                                                                                                                    
                                                                                                                                    
                                                        Observation Summary                                                         
                                                                                                                                    
                                                   Observation      Base  Compare                                                   
                                                                                                                                    
                                                   First Obs           1        1                                                   
                                                   First Unequal       1        1                                                   
                                                   Last  Unequal     141      141                                                   
                                                   Last  Match       141      141                                                   
                                                   Last  Obs         142        .                                                   
                                                                                                                                    
                           Number of Observations in Common: 141.                                                                   
                           Number of Observations in A1.DCID261220_UAT but not in A1.DCID261221_TEMP: 1.                            
                           Total Number of Observations Read from A1.DCID261220_UAT: 142.                                           
                           Total Number of Observations Read from A1.DCID261221_TEMP: 141.                                          
                                                                                                                                    
                           Number of Observations with Some Compared Variables Unequal: 141.                                        
                           Number of Observations with All Compared Variables Equal: 0.            
