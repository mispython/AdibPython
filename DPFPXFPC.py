below is in my code:

# Character lengths (char columns only — numerics have no LENGTH in SAS)
SAS_LENGTHS = {
    "TICKETNO": 7, "CUSTNAME": 26, "NEWIC": 20, "SALESID": 8,
    "ROLLOVER": 1, "CONVERTIND": 1,
    "DEALERID": 8, "MANAGERID": 8, "CUSTICKETNO": 15, "BRANCH": 5,
    "PRODUCT": 10, "INVCURR": 3, "ALTCURR": 3, "NEWDEAL": 1, "STATUSIND": 2,
}


but below is when compared, mind that my dataset is uat

     The COMPARE Procedure                                                        
                                      Comparison of A1.DCID261220_UAT with A1.DCID261220_PROD                                       
                                                           (Method=EXACT)                                                           
                                                                                                                                    
                                                         Data Set Summary                                                           
                                                                                                                                    
                                Dataset                      Created          Modified  NVar    NObs                                
                                                                                                                                    
                                A1.DCID261220_UAT   22DEC26:14:21:48  22DEC26:14:21:48    33     142                                
                                A1.DCID261220_PROD  22DEC26:06:30:33  22DEC26:06:30:33    33     142                                
                                                                                                                                    
                                                                                                                                    
                                                         Variables Summary                                                          
                                                                                                                                    
                                         Number of Variables in Common: 33.                                                         
                                         Number of Variables with Differing Attributes: 6.                                          


                                                                                                                                    
                                                                                                                                    
                                       Listing of Common Variables with Differing Attributes                                        
                                                                                                                                    
                                            Variable   Dataset             Type  Length                                             
                                                                                                                                    
                                            TICKETNO   A1.DCID261220_UAT   Char       6                                             
                                                       A1.DCID261220_PROD  Char       7                                             
                                            CUSTNAME   A1.DCID261220_UAT   Char      24                                             
                                                       A1.DCID261220_PROD  Char      26                                             
                                            NEWIC      A1.DCID261220_UAT   Char      12                                             
                                                       A1.DCID261220_PROD  Char      20                                             
                                            SALESID    A1.DCID261220_UAT   Char       5                                             
                                                       A1.DCID261220_PROD  Char       8                                             
                                            DEALERID   A1.DCID261220_UAT   Char       7                                             
                                                       A1.DCID261220_PROD  Char       8                                             
                                            MANAGERID  A1.DCID261220_UAT   Char       7                                             
                                                       A1.DCID261220_PROD  Char       8                                             


                                                                                                                                    
                                                                                                                                    
                                                        Observation Summary                                                         
                                                                                                                                    
                                                   Observation      Base  Compare                                                   
                                                                                                                                    
                                                   First Obs           1        1                                                   
                                                   First Unequal       1        1                                                   
                                                   Last  Unequal     142      142                                                   
                                                   Last  Obs         142      142                                                   
                                                                                                                                    
                                 Number of Observations in Common: 142.                                                             
                                 Total Number of Observations Read from A1.DCID261220_UAT: 142.                                     
                                 Total Number of Observations Read from A1.DCID261220_PROD: 142.                                    
                                                                                                                                    
                                 Number of Observations with Some Compared Variables Unequal: 142.                                  
                                 Number of Observations with All Compared Variables Equal: 0.   
