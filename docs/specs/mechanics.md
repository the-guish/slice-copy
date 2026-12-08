slice-copy mechanics move around update_key and seek_key

and run modes: update / backfill / refresh

update_key needs to be a field that tracks when the source record was last updated.

seek_key will be a field that allows to retrieve records in delimited pages in a certain order. typically it will be the record creation date, but other fields could be ok, as far as it is immutable after record creation. it does not need to be in the same sequence of creation. 

the first run always need to be incremental updates, that will ensure you are picking all updates and only need to complete backfill.

slice-copy will start doing backfill from the seek_from value, requesting pages and ingesting them in the destination.

backfill will stop when it reach the first incremental update checkpoint.

max_page