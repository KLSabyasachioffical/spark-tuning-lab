# Spark Tuning Lab

A slow PySpark job, fixed one change at a time and measured at every step. It went from **16 seconds to under 2** with the same answer.

**[See the results in your browser](https://klsabyasachioffical.github.io/spark-tuning-lab/)**

## The job

Revenue in USD by region and day for the last week, from 6 million orders and 1 million customers.

| Step | Change | Median time | Data read | Data shuffled |
|---|---|---|---|---|
| 0 | Original: CSV files and Python functions | 16.00s | 514 MB | 11.8 MB |
| 1 | Replace Python functions with Spark's own | 4.35s | 514 MB | 11.8 MB |
| 2 | Parquet files split by date | 1.71s | 6.8 MB | 11.3 MB |
| 3 | Broadcast the customer columns | 1.65s | 6.8 MB | under 0.1 MB |

Step 3 made almost no difference to the time on one machine. It did remove the shuffle, which matters more on a cluster, where shuffled data crosses the network.

## A fix that made things worse

In a second job, one customer owns 40% of the orders, so one join task gets most of the rows.

| Version | Median time | Data shuffled |
|---|---|---|
| Skewed join | 3.93s | 65 MB |
| Salted join (the usual advice) | 7.28s | 173 MB |
| Broadcast join | 2.94s | under 0.1 MB |

Salting spread the rows more evenly, but it copied every customer row 8 times and shuffled far more data. Here that cost more than the skew did.

## How it was measured

- Adaptive execution, automatic broadcast joins and 200 shuffle partitions were left at Spark's defaults.
- Each time is the median of 5 runs, after one warm-up run that isn't counted.
- The benchmark stops if any version returns a different answer.
- Data read, data shuffled and rows per task come from Spark's own event log.

## Run it

You need Python 3.13, Java 17 or 21, about 1 GB of disk space and 6 GB of free memory.

```bash
pip install -r requirements.txt
python -m tuning.benchmark   # takes about 5 minutes
python -m tuning.page        # rebuilds the web page
python -m pytest             # quick tests on small data
```

To try smaller data: `python -m tuning.benchmark --orders 500000 --customers 50000`

## Limits

These results come from made-up data on one machine with 2 CPU cores. A real cluster has network costs, more memory and more parallel tasks, so the gains will differ, and salting may well help there. Broadcasting only works when the smaller table fits in each worker's memory.
