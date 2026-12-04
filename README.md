# Airflow and dbt templates for loading SpecStream ready lists into Postgres, BigQuery or Snowflake

Data engineering templates for [SpecStream](https://specstream.ai/data?src=gh-airflow-dbt), the live web data engine: an Apache Airflow DAG that loads ready lists into your warehouse every day and pays only for rows your key has not had, and a dbt project that types them into staging views and a grant deadlines table. With no key, every run loads each list's 10 newest rows for free, so the whole pipeline runs before you spend a cent.

Tested end to end on December 2, 2026: Airflow 3.4.0 ran the DAG against Postgres 16 (30 rows from three lists), Airflow 2.10.4 parsed it with no import error, and `dbt build` passed 12 of 12 models and tests.

```
dags/specstream_ready_lists.py     Airflow 2 and 3: create table, fetch each list (mapped), load with ON CONFLICT DO NOTHING
specstream_ingest/                 the fetch, standard library only, runs without Airflow
dbt/models/staging/                stg_specstream_grants, stg_specstream_funders, stg_specstream_nonprofits
dbt/models/marts/                  fct_grant_deadlines: one row per open opportunity, newest load wins
dbt/macros/json_text.sql           json_text, safe_number, safe_date for Postgres, BigQuery and Snowflake
```

## Run the fetch on its own

```bash
git clone https://github.com/specstream/airflow-dbt-specstream-pipelines
cd airflow-dbt-specstream-pipelines
python -m specstream_ingest /data/grants          # live, no key, nothing charged
```

```
Open federal grant opportunities: 1,097 rows. Fetched 10 free sample rows.
7155121201e54a903f13ff4d5fb39800 {"Agency": "Office for Victims of Crime", "Assistance listings": "16.582 Crime Victim Assistance/Discretionary Grants ...
```

## Airflow

Put `dags/` and `specstream_ingest/` side by side in your DAGs folder, install the Postgres provider (`requirements-airflow.txt`) and add one connection:

```bash
export AIRFLOW_CONN_SPECSTREAM_WAREHOUSE=postgresql://user:password@host:5432/warehouse
airflow dags test specstream_ready_lists 2026-12-02
```

Each run creates `raw.specstream_rows (page, row_id, payload jsonb, loaded_at)` if missing, fetches every list in `LISTS` in parallel and appends the rows it does not hold. Change `LISTS` to any dated list at [specstream.ai/data](https://specstream.ai/data). The 90 day window reaches back past a source that updates monthly or quarterly, such as foundation returns, and repeat rows cost nothing:

```python
LISTS = ["/data/grants", "/data/funders/cause/education", "/data/nonprofits/category/health-care/texas"]
```

To take real rows instead of the free sample, set Airflow Variables, the key in your secrets backend:

| Variable | Value |
|---|---|
| `SPECSTREAM_API_KEY` | from Agents & API at [specstream.ai/workspace](https://specstream.ai/workspace) |
| `SPECSTREAM_MAX_CENTS` | the most each list may cost per run, such as `500` |
| `SPECSTREAM_SINCE_DAYS` | how many days back each run reads, `90` by default |

Each run reads the rows dated in that window. A row costs 5¢ the first time your account takes it and comes again free after, so overlapping windows and task retries never pay twice, and `ON CONFLICT DO NOTHING` keeps one copy. A new account gets $2 of credit with no card.

## A monitor on any list

Scheduled daily, the DAG is a monitor: each run picks up the rows its sources added since the last one, on each source's own schedule. Grants.gov opportunities arrive daily, newly ruled nonprofits as the IRS updates its master file, and new Form 990-PF returns as the IRS publishes them. Each row is charged once. Point `LISTS` at the slice you watch, such as `/data/grants/eligible/nonprofits-501-c-3/closing-30-days`, and alert on new `row_id`s. For signals SpecStream watches on the live web, such as funding rounds, layoffs and new executives, see [specstream.ai/signals](https://specstream.ai/signals).

## dbt

```bash
pip install dbt-postgres                 # or dbt-bigquery, dbt-snowflake
cp dbt/profiles.example.yml ~/.dbt/profiles.yml
cd dbt && dbt build --target postgres
```

Values arrive as text with a blank where the source has none. The macros read a JSON key (names may hold spaces, such as `Award ceiling`) and cast it safely, so a blank becomes `NULL` and never fails a model:

```sql
{{ safe_number(json_text('payload', 'Award ceiling')) }} as award_ceiling,
{{ safe_date(json_text('payload', 'Closes')) }}          as closes_on,
```

Each macro dispatches per adapter: `->>` and a regex guard on Postgres, `json_value` and `safe_cast` on BigQuery, `payload:"key"` and `try_to_number` on Snowflake. For BigQuery or Snowflake, swap the DAG's `load` task for that provider's hook and keep `payload` as a `JSON` or `VARIANT` column; the models stay as they are.

```sql
select title, agency, closes_on, award_ceiling
from analytics.fct_grant_deadlines
where closes_on >= current_date
order by closes_on;
```

## Prices

| | Price |
|---|---|
| Free sample of any list | free, no key |
| Rows by API | 5¢ a row the first time, free after |
| A whole list as CSV or Excel, from its page | 5¢ a row for the first 2,000 rows and 1¢ after, $15 at least |
| [Monthly Pro Pass](https://specstream.ai/v1/billing/credit-plans/checkout?plan=starter) | $49 a month: 5,000 ready list rows a month across every list and $49 of API credit |
| Free credit on sign-up | $2, which is 2,000 fast searches, no card |
| Fast web search / Extract API | $1 per 1,000 searches / $0.80 per 1,000 pages |

## Links

* Every ready list: [specstream.ai/data](https://specstream.ai/data)
* Federal grants: [specstream.ai/data/grants](https://specstream.ai/data/grants)
* Foundation funders: [specstream.ai/data/funders](https://specstream.ai/data/funders)
* Nonprofits: [specstream.ai/data/nonprofits](https://specstream.ai/data/nonprofits)
* Prices: [specstream.ai/pricing](https://specstream.ai/pricing)

## Related data and plans

* Open samples with DOIs: [UK new companies 2026](https://zenodo.org/records/24810777), [industrial manufacturers in 45 countries](https://zenodo.org/records/24808956) and [chain store locations across 11 countries](https://zenodo.org/records/24814024)
* API reference, quickstarts and the MCP server: [specstream.ai/docs](https://specstream.ai/docs)
* Every request ready to run in Postman: [SpecStream API collection](https://www.postman.com/specstream-9463290/specstream/collection/b1o0cmn/specstream-api)
* Ready datasets searched in plain words: [dataset finder](https://specstream.ai/tools/dataset-finder)
* Current offers: [specstream.ai/deals](https://specstream.ai/deals)
* Monthly plans: Starter $49, Growth $199 and Scale $499, each fee paid back as API credit; Enterprise from $2,500 a month. Every new account starts with $2 of credit, no card: [specstream.ai/pricing](https://specstream.ai/pricing)

## License

MIT. The data keeps the terms of its official source.
