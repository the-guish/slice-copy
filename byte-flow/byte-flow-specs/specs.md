
## CONSTITUTION

 project name: byte-flow-                                                                                                                                    
  domain: a python library that does the E and the L in the ETL. It provides  abstract workflow patterns for synchronizing two datasources, source and destination.  
  You can write your connectors for: Files, Databases, APIs. byte-flow- will take care of:                                                                    
      - incremental updates                                                                                                                                          
      - backfill                                                                                                                                                     
      - checkpoint timestamps                                                                                                                                        
  principles:                                                                                                                                                        
    - minimal footprint and dependencies.                                                                                                                            
    - no pip requirements unless absolutely needed. any dependency added should be mainstream and mature, of the level of requests, fastapi, pandas, psycopg2,       
  airflow                                                                                                                                                            
    - it does not bring any infrastructure. you run it. Airflow is natively supported. but byte-flow--core should be able to run standalone, without airflow. 
   A separate library should be created for Airflow integration.                                                                                                     
    - we don't use too granular unit tests, that makes refactors harder, we instead focus in high level integration tests that reach the different code paths        
  throught setting up the right scenario.                                                                                                                            
    - we rely on proper abstractions through abc or protocols with dependency injection.                                                                             
    - we don't use artificial mocks unless absolutely needed, when we do, we use specset=True  


## SPECS

### partition keys
byte-flow- handles partition keys, it could be a string, a number or a date. sources and destination must declare if they support          
partition keys. when a source declare supporting a partition key it should be able to return a "slice" per partition key. A destination supporting partition keys    
should be able to ingest a "slice" associated with a partition key. Some sources and destination may not support partition key, that's ok. If the user wants to      
create a new "stream" with partition key and either source or destination do not support it, byte-flow- will reject the creation. 


### stream definition
the user will define a new stream by declaring in a .yaml file:                                                                                                      
source:                                                                                                                                                              
   connector: (postgres, jira, github, snowflake, s3, local folder)                                                                                                  
   channel: (table for databases connectors, or issues, users, for Jira, or Pull requests, repos, branches for Github, etc)                                          
   updated_timestamp_field: by default "updated_at"                                                                                                                  
   sync_from: starting date that will be used for backfiling limit.                                                                                                  
destination:                                                                                                                                                         
   connector: (postgres, snowflake, s3, local folder will be the typical use cases, API based like Github Jira are supported as far the source-destination are a     
perfect match) byte-flow- does not do any transformation or field mapping. It transports data as it is.                                                       
partition_strategy: (could be omitted)                                                                                                                               
   partition_key: (none or a field available in source channel)                                                                                                      
   partition_key_bucketing: date_to_char (eg. yyyy-mm-dd or yyyy-mm-dd-hh24 or just yyyy-mm) mod for int values eg % 1000 or % 100000, etc. substr for strings       
 

### incremental runs

when the user executes bytes-flow- in incremental mode, the flow will:                                                                                        
- verify in the checkpoint table what was the last timestamp that stream did incrementally ran. name it slice_begin                                                  
- query the source for a slice with updated_at greater than that slice_begin. optionally, if partition strategy is defined will request for a partition key. it will 
 use the "slice_limit" at the source for the "up to" filter.                                                                                                         
- ingest the slice(s) in the destination                                                                                                                             
- update the checkpoints table with the relevant timestamps for that stream ( and partition key if applicable)  

### backfill

when the user executes bytes-flow- in backfill mode, the flow will:
- look for the required timestamps and partitions in the checkpoints table.
- ask the sources for the corresponding slices by partitions
- ingest the slices into destination
- update checkpoints table

