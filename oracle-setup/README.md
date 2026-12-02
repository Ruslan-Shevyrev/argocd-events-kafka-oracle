# Oracle setup

## Application schema

Run [01_application_schema.sql](01_application_schema.sql) in SQLcl or SQL*Plus
as the schema owner on a fresh database. The application queries use
unqualified table and sequence names. This setup assumes the producer and
consumer connect as that owner through `APEX_USER`. For a legacy schema,
use the name mappings in the [project README](../README.MD#oracle).

| Object | Purpose |
| --- | --- |
| `ARGOCD_INFO` | Argo CD endpoints and API credentials |
| `ARGOCD_APPS` | Current application state per Argo CD instance |
| `ARGOCD_SILENCE_EVENTS` | Operation records with a unique key on instance, application and start time |
| `ARGOCD_SILENCE_EVENTS_SEQ` | Generates operation record IDs |
| `ARGOCD_CTX` | Last processed event time per Argo CD instance |

Add one row to `ARGOCD_INFO` for each producer configuration. Supply the real
token at deployment through a bound parameter. Match `ARGOCD_ID` to the
producer's numeric `ARGOID` setting. Store the protocol in `HOST_NAME`, for
example `https://argocd.example.com`. Leave `API_PATH` null for the server root,
or use a prefix such as `/argocd` without a trailing slash.

```sql
INSERT INTO ARGOCD_INFO (ARGOCD_ID, HOST_NAME, PORT, API_PATH, API_TOKEN)
VALUES (:argocd_id, :host_name, :port, :api_path, :api_token);

COMMIT;
```

## Application queries

Keep [sql/](../sql/) alongside the application directories when deploying.
Both services read their queries from that directory at startup.
