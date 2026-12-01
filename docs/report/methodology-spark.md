### Methodology – Spark

The Spark stage turns the raw event stream into dyad-level sentiment and conflict measures. It runs on Databricks Free
Edition (serverless compute) over Delta tables in Unity Catalog, in three notebooks:

| Notebook | Purpose |
| --- | --- |
| `03_dyad_tone_index` | cleaning, dyads, the rolling tone index and the weekly features |
| `04_actor_network` | the country-to-country network and its centrality rankings |
| `05_skew_salting_ab` | the data-skew experiment |

A flag (`SAMPLE_MODE`) switches every notebook between the October 2026 sample and the full year. The two modes write
to separately named tables, so a sample run can never overwrite full-data results. The transformation logic lives in
one Python module (`dyad_common.py`). The notebooks call it, and a local test suite runs the same functions on
hand-constructed data whose correct results are known (Section 3.2.9).

**Data used for the figures below.** All numbers in this section come from the run of notebooks 03–05 on the October
2026 sample (`SAMPLE_MODE = true`, files 2026-10-01 to 2026-10-31, 3,195,940 raw rows). The full-year
run (November 2025 to October 2026, 37,225,966 rows) uses the same notebooks with the flag switched; the results
reported here are from the October sample.

#### 3.2.1 Input and typing

The input is the events table produced by the cleaning stage (Methodology – MapReduce, Pig & Hive). If that
table is not present in a workspace, the notebook falls back to the raw table (`events_bronze`, all 58 GDELT columns
stored as strings) and applies the same rules itself. It prints which source was used, so results from the two paths
cannot be confused. The cleaned table is used only if it covers every file month of the run; if a month is missing
(for example, when the cleaning stage was run on the sample month only), the notebook falls back to the raw table and
says so, instead of silently analysing part of the year. Both paths apply the same rules in the same order, including
the same tie-breaks when choosing which copy of a duplicated event to keep, so they select identical events. The
reported run used the raw table with the in-notebook rules (`events_bronze`, fallback path), because the cleaned table
was not present in the workspace where the notebooks were run.

The raw table is partitioned by the year and month of the file date (`DATEADDED`). Every read filters on these
partition columns, so Delta skips the files of other months using its transaction log alone. The physical plan
confirms the pruning:
`PartitionFilters: [isnotnull(file_year), isnotnull(file_month), (file_year = 2026), (file_month = 10)]`.

Only the 13 columns the analysis needs are read and typed:
- **Numbers** use `try_cast`. Serverless Spark runs in ANSI mode, where an ordinary cast of one malformed value raises
  an error and aborts the job. `try_cast` returns NULL instead, and the row is then removed by a validity rule and
  counted.
- **Dates** use the same principle: a check for an eight-digit value followed by `try_to_timestamp`.
- **CAMEO event codes stay strings.** `010` and `10` are different codes, and numeric typing would destroy the leading
  zeros.

#### 3.2.2 Cleaning and dyad construction

The cleaning and dyad rules are applied as a single classification. Each row receives the first rule it fails, so the
removed rows add up exactly to the input and one aggregation reports the effect of every rule (table below).

The table counts rows removed from the **raw** events. The reported run read the raw table directly, so the counts
come from the Spark stage's own funnel (`m3_cleaning_funnel_sample`).

| Rule | Rows removed (October 2026) | Share of input |
| --- | ---: | ---: |
| Missing event identifier | 0 | 0.0% |
| Duplicate event identifier (earliest report kept) | 0 | 0.0% |
| Invalid event or file date | 0 | 0.0% |
| Either actor without a country code | 2,407,354 | 75.3% |
| Either actor coded as a region rather than a state | 56,435 | 1.8% |
| Country code not in the CAMEO list | 1,462 | 0.05% |
| Both actors in the same state (domestic event) | 189,895 | 5.9% |
| Missing tone, quad class or mentions | 0 | 0.0% |
| **Eligible dyadic events** | **540,794** | **16.9%** |

The rows add up exactly to the 3,195,940 input rows. The largest loss is structural rather than a data-quality problem:
three quarters of GDELT events have at least one actor without a country (for example an unnamed "police" or
"protesters"), so they cannot belong to a country dyad. Region codes appeared in 102,357 actor values, led by Europe
(`EUR`, 43,563) and Africa (`AFR`, 40,962). The only code outside the CAMEO list was `SSD` (South Sudan), which
appeared in 3,224 actor values and is missing from GDELT's published country lookup. These counts cover every
deduplicated event, two actor values per event, including events removed by an earlier rule such as a missing country,
so they are not the rows removed by the region and unknown-code rules in the table.

**Lookups.** Country names, the list of states and the CAMEO event descriptions come from GDELT's published lookup
files, which are kept in the repository with their checksums. Each lookup holds a few hundred rows. They are joined
to the event stream as **broadcast joins**: every task receives a full copy of the lookup and joins its slice of
events locally, without shuffling the event stream. The joins are hinted explicitly, and the physical plan shows
`BroadcastHashJoin` operators.

**Code mapping.** Before the rules are applied, the sub-state codes for the West Bank and Gaza Strip are mapped to
Palestine and Baghdad to Iraq. This rule is shared with the cleaning stage. It rewrote 0
actor values in the October 2026 run, so it had no effect on that month; it is kept for consistency with the cleaning
stage and for months in which these codes occur.

**Dyads.** Each eligible event is assigned to an unordered dyad by sorting its two state codes (key `CHN_USA` for both
USA→CHN and CHN→USA events). The original direction is kept for the network analysis.

#### 3.2.3 Recency filter and complete periods

GDELT files contain many references to past events. The oldest event date in every month of data is about ten years
before the file date. An event row is therefore kept only if 0 ≤ `DATEADDED` − `SQLDATE` ≤ *N*.

**Choosing *N*.** *N* is taken from the observed distribution of reporting lags. It is the smallest value between 1
and 14 for which extending the window by one more day would add less than 0.5 % of the eligible rows. This rule
selected *N* = 1 day. The filter keeps 97.6% of eligible rows (528,044 of 540,794): 97.4% were reported on the day
they occurred and a further 0.3% one day later. The rows removed are references to older events: 0.8% between 2 and
7 days old, 0.9% between 8 and 30 days, and 0.7% more than 30 days old (lag-distribution table, notebook 03).

**Complete periods.** Because events are dated by `SQLDATE` but loaded by file date, the first and last days of the
range are incomplete. Day *d* is complete only if:
- *d* is not earlier than the first file date, and
- *d* + *N* is not later than the last file date.

Only complete days are used, and only Monday-to-Sunday weeks lying entirely within them. In the October 2026 run the
complete days were 1 to 30 October, giving 3 complete weeks (starting 5, 12 and 19 October) and 515,739 clean events
in 6,219 dyads.

#### 3.2.4 Two-step aggregation and the rolling tone index

**Step 1: dyad-day sums.** Events are first aggregated into one row per dyad per day. The row holds sums, not
averages: event count, Σ NumMentions, Σ AvgTone·NumMentions, counts per quad class, and material-conflict counts.
Sums can be re-aggregated over any window and divided at the end. The tone of any window *W* is then an exact
mentions-weighted mean over all its events:

$$\text{tone}(d, W) = \frac{\sum_{e \in W} \text{AvgTone}_e \cdot \text{NumMentions}_e}{\sum_{e \in W} \text{NumMentions}_e}$$

This weights a day with one report and a day with a thousand reports by their actual volume. An average of daily
averages would weight them equally. Because `NumMentions` is heavy-tailed, a log-weighted variant (weight
log(1 + NumMentions)) and the unweighted mean are also computed, so the model can test how sensitive results are to
the weighting.

**Step 2: rolling window.** The rolling index is computed with a Spark SQL window function:

```sql
SUM(sum_tone_x_mentions) OVER w / NULLIF(SUM(sum_mentions) OVER w, 0)
WINDOW w AS (PARTITION BY dyad ORDER BY day_num RANGE BETWEEN 6 PRECEDING AND CURRENT ROW)
```

The frame is a `RANGE` frame over the day number, so it always covers the seven *calendar* days ending on the current
day, however many of them had events. A `ROWS` frame would cover the last seven *active* days, which for a quiet
dyad can span several weeks. The local tests check this on a dyad with a six-day gap.

The result is a table with one row per dyad per active day, keyed `dyad#yyyyMMdd`. Rows are kept from the first day with a full 7-day window (7 October in the October run). The table feeds the
HBase serving layer (described with the system architecture and performance results). In the October run, the
37,485 dyad-day rows produced 30,368 daily index rows.

#### 3.2.5 Weekly feature table and leakage control

Weekly sums are built from the same dyad-day table and placed on a **dense calendar**: every selected dyad × every
complete week, with zero counts for weeks without events. Without the dense calendar, the `LAG` function would compare
a week with the previous *active* week rather than the previous calendar week.

**Features.** All are computed with backward-looking window functions only:
- this week's weighted, log-weighted and unweighted tone;
- last week's tone and the one-week change;
- the weighted tone of the previous four weeks, and this week's deviation from it (`tone_drop_vs_trailing4`, the
  signal in the research question);
- counts per quad class, the conflict share, and the trailing four-week mean and standard deviation of material
  conflict.

**Targets.** Next week's material-conflict count and share are added with `LEAD` and named with a `label_` prefix,
so they cannot be mistaken for features.

**Leakage controls:**
1. no window uses future rows except the labelled targets;
2. dyads are selected using only the first half of the weeks (rounded up), so the later weeks do not influence which
   dyads are studied. With three weeks this is the first two, so only the third week is outside the selection period;
3. no scaling is fitted in this stage;
4. network centrality, which uses the whole period, is not used as a feature.

In the October run, 2,019 dyads averaged at least five events per week over the first two of the three weeks.
The table has 2,019 dyads × 3 weeks = 6,057 rows, and the notebook's checks confirmed that its event totals (342,264
events) equal those of the dyad-day table for the same dyads and weeks.

#### 3.2.6 Partition tuning

Two choices control parallelism in this stage.

**Shuffle partitions.** Spark's default of 200 shuffle partitions suits shuffles of several gigabytes, but would
create many near-empty tasks here. The number is instead derived from the input size:
- one partition per 500,000 input rows (about 50 MB of the narrow typed rows, inside the usual 16–128 MB range);
- rounded up to a multiple of eight;
- bounded between 8 and 200.

The count is sized from the rows the notebook actually reads. For the raw table that is 8 partitions for the sample
month and 80 for the full year. When the input is the already-cleaned table, which has fewer rows, the count is lower.
The October run read 3,195,940 rows and used 8 shuffle partitions. On
serverless compute the setting was applied (the notebook read back `spark.sql.shuffle.partitions = 8`). Adaptive query execution then merges
any remaining small partitions at run time.

**Repartitioning by dyad before the window functions.** A window partitioned by dyad needs all rows of a dyad in the
same task. The dyad-day table is explicitly hash-partitioned by dyad, into a partition count sized from its own row
count (8 partitions for 37,485 dyad-day rows in the October run). Spark reuses that partitioning for the window, so the physical plan contains exactly
one `hashpartitioning(dyad)` exchange in front of the `Window` operator and no second shuffle. This is verified in
the local test suite, and the plan is printed in the notebook.

The resulting partitions held 4,850 rows at most against a median of 4,702.5 (max/median 1.03; the largest
partition held 12.9% of the rows, against a fair share of 12.5%). The
largest dyad sets a floor on the largest partition, because one dyad is never split.

#### 3.2.7 Actor network

A directed graph is built with one node per state. Each edge goes from the initiating state (Actor 1) to the target
(Actor 2), weighted by the number of events. There are two graphs: all events, and material conflict only. The edge
list is aggregated in Spark SQL from the clean events (11,016 directed edges among 200 states for all 515,739 events, and 3,642 edges among 195 states for the 65,997
material-conflict events).

For each state the following are computed:
- **degree:** the number of distinct partners (in, out, total);
- **strength:** the number of events (in, out, total);
- **normalised strength,** which corrects for media prominence, in three forms:
  - the state's share of all graph activity;
  - events per partner;
  - for the conflict graph, the share of the state's own events that are material conflict;
- **weighted PageRank** with damping 0.85.

Rankings use `RANK()` window functions within each graph.

**PageRank without GraphFrames.** The GraphFrames library requires a JAR, which Free Edition cannot install, so
PageRank is implemented directly. The graph is small (at most 233 nodes and, in the October run, 11,016 edges), so the power
iteration runs on the driver over the edge list that Spark aggregated. Running it as distributed Spark jobs would
spend more time on job scheduling than on computation. The same update is also implemented as Spark DataFrame
operations (one join and one aggregation per step). Its result after three steps agrees with the driver
implementation to within 8.3 × 10⁻¹⁷ (all events) and 5.6 × 10⁻¹⁷ (conflict); the notebook asserts a difference
below 10⁻⁹. This shows the distributed formulation is equivalent. Iteration converged after 38 steps for the
all-events graph and 56 steps for the conflict graph.

In the October run, the most central states by PageRank in the all-events graph were the United States, Russia,
Israel, Ukraine and the United Kingdom. In the conflict graph they were the United States, Russia, Israel, Ukraine
and Iran. The United States alone accounts for 15.3% of all graph activity (strength) and has 194 distinct partners.

Raw strength and PageRank largely reflect media prominence. Ranking by conflict share, among states with at least two
events per day (60 events in the 30-day window), gives the Cayman Islands, Yemen, the Occupied Palestinian Territory,
Djibouti and El Salvador. The Cayman Islands rank first on only 96 events (32 of them conflict), which shows how
sensitive a share is at low counts. Yemen and Palestine, with several thousand events each, are the substantive
results.
Because centrality is computed over the whole period of the run, it is descriptive and is not used as a model feature.

#### 3.2.8 Above and beyond: data skew and salting

**Problem.** GDELT is dominated by a few countries: in the October run the United States alone is the Actor-1
country of 30.2% of the 1,784,535 events with a country code (538,249 rows), and the United Kingdom of 5.1%. In any shuffle keyed by country, all of that key's rows go to a single task, and the
stage waits for it. With 64 partitions, a balanced shuffle would give each partition 1.6 % of the rows.

**Remedy.** Salting splits each hot key into several sub-keys:
- A key is hot if it holds more than one partition's fair share of rows (1/64).
- It receives ⌈share × 64⌉ salt buckets. In the October run 13 of 218 keys were hot: USA (20 buckets),
  GBR (4), ISR and RUS (3 each), and AUS, CAN, CHN, FRA, IND, IRN, NGA, SAU and UKR (2 each).
- Each row's salt is a hash of its event identifier modulo the key's bucket count. A hash rather than a random number
  keeps the assignment reproducible when a task is retried.
- **Aggregations** become two-stage: aggregate per (key, salt), then combine the few partial rows per key.
- **Joins** copy the small side once per salt bucket of its key, and join on (key, salt).

**Experimental design on serverless compute.** Free Edition blocks most Spark configuration changes, and adaptive query
execution (AQE) cannot be relied on to be off. The experiment therefore avoids configuration entirely:
- every shuffle uses an explicit `repartition(64, …)`, which AQE does not merge;
- a `shuffle_merge` hint forces a sort-merge join where Spark would otherwise broadcast the small table;
- partition sizes are measured with `spark_partition_id()`, because neither the RDD API nor the Spark UI is
  available;
- timings run each version once as a warm-up, then 3 times alternating with the other version, executing
  the full plan into a no-op sink, and report the median;
- every salted result is asserted equal to its unsalted counterpart.

AQE's built-in skew-join handling only splits partitions larger than 256 MB (the default threshold) and five
times the median. Serverless compute did not report the values of these settings (the notebook printed them as
empty), so the default is assumed. The partitions in this experiment are far below that threshold, so AQE should not hide the effect.

| Experiment | Before (key) | After (key + salt) |
| --- | --- | --- |
| A · largest partition (rows) | 568,015 | 92,068 |
| A · max / median partition size | 57.28 | 3.91 |
| A · share of rows in the largest task | 31.8% | 5.2% |
| B · aggregation, median wall time (s) | 0.66 | 0.93 |
| C · sort-merge join, median wall time (s) | 0.75 | 0.96 |

**Result.** Salting cut the largest partition from 568,015 to 92,068 rows (max/median 57.28 → 3.91; the largest
task's share of the rows fell from 31.8% to 5.2%). Salted and unsalted results were identical for all 218 keys in the
aggregation, and both joins returned the same 1,784,535 rows and the same total. Wall time rose rather than fell: the
aggregation went from a median of 0.66 s to 0.93 s (+40%) and the join from 0.75 s to 0.96 s (+29%). At this data
size even the largest partition is processed in a fraction of a second, so the fixed cost of salting (an extra small
shuffle, or the copied small side) outweighs the gain, and timings on shared serverless compute vary from run to run.

The partition-level evidence is the finding. A speed-up would appear once the hot partition is large enough to
dominate the stage, for example on a multi-year history.

For comparison, partitioning the clean events by dyad instead of by country already reduces the largest partition's
share to 7.1% (Experiment A, context row: max/median 5.8). This is why the main pipeline, which partitions by dyad, does not need
salting.

#### 3.2.9 Validation

Correctness is checked at three levels:
- **Unit tests.** `tests/test_dyads_local.py` runs the shared functions on hand-constructed data with ANSI mode on.
  It checks the lookups, the cleaning rules, dyad symmetry, the `RANGE` frame across missing days, the ratio-of-sums
  weighting, the dense weekly calendar, the single exchange before the window, PageRank against a closed-form
  solution, and the exactness of salted aggregations and joins.
- **Contract checks in the notebook.** Each run asserts that the weekly table has exactly dyads × weeks rows, that
  row keys are unique, that no week without events has a tone, that labels are missing only in the final week, and
  that the event totals in the weekly table equal those in the dyad-day table (no rows lost or duplicated).
- **Reconciliation with the ingestion stage.** The October 2026 sample has the same row count on Databricks and on
  the local Hadoop cluster (3,195,940; System Architecture & Parallel Dataflow section).

#### 3.2.10 Limitations of the method

- **PageRank on the driver.** PageRank is computed on the driver because the graph is small. A much larger graph
  would need the distributed version, which is implemented but only run for three verification steps.
- **Noisy timings.** Serverless compute is shared and its size is fixed, so the skew timings carry run-to-run noise
  and cannot be repeated on a controlled cluster size.
- **The time axis and when features are known.** Using the event date with an *N*-day reporting window means a week's
  features are only final *N* days after the week ends. A real-time system would act on slightly incomplete data.
- **Short sample for the weekly features.** The October run has only three complete weeks, so the trailing four-week
  features never have four earlier weeks. They use at most two, and `tone_drop_vs_trailing4`, the signal in the research
  question, is NULL in the first week. Dyad selection also uses two of the three weeks. The October table therefore
  shows that the pipeline works, but it is too short to test the research question.
- **Measurement.** All measures inherit the limitation discussed in the Problem Formulation: they describe news
  coverage of events, not the events themselves.
