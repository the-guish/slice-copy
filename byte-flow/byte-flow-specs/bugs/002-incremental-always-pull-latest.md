At engine.py incremental mode uses latest page end as the next timestamp to fetch pages from.

As far as there is no new records that will continue fetching the latest record and asking destination to ingest it.

Even when destination is idempotent, it adds noise and waste resources.

Instead it could use the seek window from the config to know when to not expect new records.

Let's say the last updated record has 14:33 and the user scheduled incremental every 10 mins.

Source pulls updated_at >= filter_value.

Runs are right now:

14:30 no new records
14:40 record found and ingested
14:50 same record found and sent to destination
15:00 same record found and sent to destination
15:10 same repeats forever, or until a new record is updated.

Using the seek span as limit it would be:


14:30 no new records
14:40 record found and ingested
14:50 same record found and sent to destination
15:00 same record found and sent to destination
15:10 repeats
16:00 same record found and set to destination. but... because last record found is older han a full seek window the checkpoint will move to the start of that next window 15:00, and will stay there until a new record appear.


