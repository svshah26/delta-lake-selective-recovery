"""Workload specification: actual TLC input features, hypothetical derivations."""
TABLES=("trips","fare_calc","tip_calc","reconciliation","quality","report")
DERIVED=TABLES[1:]
DEPS={"fare_calc":("trips",),"tip_calc":("trips",),
      "reconciliation":("fare_calc","tip_calc"),
      "quality":("reconciliation","trips"),"report":("reconciliation","quality")}
FAULT_DELTA=707
TASKS=("ingest",*("clean_"+t for t in DERIVED),"inject_fault",
       *("fault_"+t for t in DERIVED),"ingest_late","recover","validate")
def entities(t,ids): return [f"{t}:{i}" for i in ids]
def values(fare,tip,zone,distance):
    f=fare+(zone%7)*10
    # All retained fare values nonnegative; integer division is exact here.
    t=tip+fare//10
    r=f+t
    q=r+distance
    return dict(fare_calc=f,tip_calc=t,reconciliation=r,quality=q,report=2*r+q)
def fault_ids(n,k):
    if not 1<=k<=500 or n<k+103 or n>1_000_000: raise ValueError("100+k+3 <= rows <= 1M and 1 <= faults <= 500")
    return tuple(range(100,100+k))

def parallel_snapshot(read_one, tables, workers=3):
    """Same full-table coverage; one observation per table. No lock or atomic view."""
    from concurrent.futures import ThreadPoolExecutor
    tables=tuple(tables)
    if not tables or len(tables)!=len(set(tables)) or workers<1:
        raise ValueError("Invalid snapshot scope")
    with ThreadPoolExecutor(max_workers=min(workers,len(tables))) as pool:
        return dict(zip(tables,pool.map(read_one,tables)))
