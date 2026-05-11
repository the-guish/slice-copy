from byteflow.core.contracts.types import Schema, FieldType

"""
CHECKPOINTS

pipeline: from config
run_mode: incremental / backfill
full_range_start: 
    - for incremental: the first time run_incremental was called, without copying data.
    - for backfill: the value of seek_from from the config
full_range_end:
    - for incremental: null
    - for backfill: the upper limit of the seek window containing the incremental full_range start.
next_run_
"""
CHECKPOINTS = Schema(
    fields={
        "pipeline": FieldType.STR,
        "run_mode": FieldType.STR,
        "full_range_start": FieldType.DATETIME,  # 
        "full_range_end": FieldType.DATETIME,
        "next_run_begin": FieldType.DATETIME
    }
)