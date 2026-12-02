# Argo CD Events to Kafka

The producer reads the Argo CD application stream and publishes events to Kafka.
The consumer reads `ARGOCD_EVENTS` and updates application state in Oracle.

## Setup

Use Python 3.11 or later. From the repository root, install the public dependencies:

```sh
python -m pip install -r requirements.txt
```

Install the deployment's `loki_logging_lib` package on both services. To use the
existing Vault integration, also make the module providing `val.Vault` available
to the producer.

Set `APEX_DSN`, `LOKI_URL`, and `LOKI_JOB_NAME` for both services.
Set `APEX_USER` and `APEX_PASSWORD` for the consumer. The producer accepts the
same credentials or loads them from Vault when they are unavailable. Vault
requires `VAULT_URL` and `VAULT_CERT_PATH`.

Set `KAFKA_BOOTSTRAP_SERVER` if the broker differs from the default
`oraapex-prod:9092`. The producer accepts `ARGOID` (default `1`) and
`ARGO_TIMEOUT` in seconds (default `10`). Settings can also come from
`config/config.ini` in the repository root, under `[db]`. The INI names for
`APEX_USER`, `APEX_PASSWORD`, and `APEX_DSN` are `USER`, `PASSWORD`, and
`DSN`. Environment variables take precedence.

## Oracle

Register the SQL files under project `argocd_events_stream` in the source
behind `APP_APEX_MICROSERVICES.V_PYTHON_SQL`. Use each filename without its
extension as the script code. Update the deployed `INSERT_ARGOCDSILENCEEVENTS`
before starting the updated consumer. Its MERGE deduplicates operation records
by Argo CD ID, application ID, and operation start time. The Oracle
`EVENTTS` value uses Moscow wall time to match existing records.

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