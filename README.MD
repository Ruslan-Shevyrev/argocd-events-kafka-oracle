# Argo CD Events to Kafka

The producer reads the Argo CD application stream and publishes events to Kafka.
The consumer reads `ARGOCD_EVENTS` and updates application state in Oracle.

## Setup

Use Python 3.11 or later. From the repository root, install the public dependencies:

```sh
python -m pip install -r requirements.txt
```

Both services log to the console. Set `LOKI_JOB_NAME` to override the service name
displayed in logs.

Fill in `DSN`, `USER`, and `PASSWORD` in `config/config.ini` or set
`APEX_DSN`, `APEX_USER`, and `APEX_PASSWORD` in the environment.
If the producer uses Vault, make the module providing `val.Vault` available
and supply `VAULT_URL`, `VAULT_CERT_PATH`, and `LOKI_URL` for that client.
The consumer uses direct Oracle credentials.

Set `KAFKA_BOOTSTRAP_SERVER` if the broker differs from the default
`oraapex-prod:9092`. The producer accepts `ARGOID` (default `1`) and
`ARGO_TIMEOUT` in seconds (default `10`). Settings can also come from
`config/config.ini` in the repository root, under `[db]`. The INI names for
`APEX_USER`, `APEX_PASSWORD`, and `APEX_DSN` are `USER`, `PASSWORD`, and
`DSN`. Environment variables take precedence.

## Oracle

For a fresh database, see the [Oracle setup before first launch](oracle-setup/README.md).

The producer and consumer load their SQL from `sql/` at startup. Include this
directory alongside `producer/` and `consumer/` when deploying, and restart the
affected service after updating its SQL files. Apply the schema DDL in `oracle-setup/` before starting either service.

For older schemas, map the original objects to their current names:

| Original object | Current object |
| --- | --- |
| ARGOCDINFO | ARGOCD_INFO |
| ARGOCDAPPS | ARGOCD_APPS |
| ARGOCDSILENCEEVENTS | ARGOCD_SILENCE_EVENTS |
| ARGOSILENCEEVENTSSEQ | ARGOCD_SILENCE_EVENTS_SEQ |

Apply these column mappings to the respective tables:

| Table | Original column names and replacements |
| --- | --- |
| `ARGOCD_INFO` | `AID` to `ARGOCD_ID`, `AHOSTNAME` to `HOST_NAME`, `APORT` to `PORT`, `APATH` to `API_PATH`, `ATOKEN` to `API_TOKEN` |
| `ARGOCD_APPS` | `AID` to `ARGOCD_ID`, `APPID` to `APP_ID`, `APPNAMESPACE` to `APP_NAMESPACE`, `APPPROJECT` to `APP_PROJECT`, `APPSERVER` to `APP_SERVER`, `APPPATH` to `APP_PATH`, `APPREVISION` to `APP_REVISION`, `APPURL` to `APP_URL`, `AHEALTH` to `APP_HEALTH`, `ATS` to `RECONCILED_AT`, `ASYNC` to `SYNC_STATUS`, `CREATED` to `CREATED_AT` |
| `ARGOCD_SILENCE_EVENTS` | `EVENTID` to `EVENT_ID`, `EVENTTS` to `EVENT_TS`, `ARGOID` to `ARGOCD_ID`, `APPID` to `APP_ID` |
| `ARGOCD_CTX` | `EVENT_AID` to `EVENT_ARGOCD_ID` |

The `INSERT_ARGOCD_SILENCE_EVENTS` script deduplicates operation records by
Argo CD ID, application ID, and operation start time. Oracle `EVENT_TS` uses
Moscow wall time to match existing records.

## Run

Run the services in separate processes:

```sh
python producer/main.py
python consumer/main.py
```

The consumer commits the Oracle transaction before committing its Kafka
position. If Oracle fails, the consumer exits and can resume from its last
committed Kafka position on restart. Invalid messages are logged with their
topic, partition, and offset and then acknowledged. An application with health
`Missing` is stored with that status. An explicit `DELETED` event removes it.

<table>
	<tr>
		<td valign="center" width="49%"><img src="https://github.com/Ruslan-Shevyrev/Ruslan-Shevyrev/blob/main/logoRS/logo_mini.gif" title="logo"></td>
		<td valign="center" width="49%"><img src="https://github.com/Ruslan-Shevyrev/Ruslan-Shevyrev/blob/main/logoRS/logoRS_FULL.png" title="RuslanShevyrev"></td>
	</tr>
</table>