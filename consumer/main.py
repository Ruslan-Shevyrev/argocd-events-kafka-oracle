import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import oracledb
from kafka import KafkaConsumer
from console_logging import setup_logger

from settings import (
    APEX_DSN,
    APEX_PASSWORD,
    APEX_USER,
    GROUP_ID,
    KAFKA_BOOTSTRAP_SERVER,
    LOKI_JOB_NAME,
    TOPICS,
)

logger = setup_logger(LOKI_JOB_NAME)

# EVENT_TS uses Moscow wall time in the existing Oracle schema.
SILENCE_DB_TIMEZONE = timezone(timedelta(hours=3))
SILENCE_WINDOW = timedelta(minutes=1)
SQL_DIRECTORY = Path(__file__).resolve().parents[1] / 'sql'
REQUIRED_SQL = (
    'DELETE_ARGOCD_APPS',
    'INSERT_ARGOCD_SILENCE_EVENTS',
    'MERGE_ARGOCD_APPS',
    'UPDATE_ARGOCD_CTX',
)


class InvalidEvent(ValueError):
    pass


def get_sql_scripts():
    return {
        code: (SQL_DIRECTORY / f'{code}.sql').read_text(encoding='utf-8')
        for code in REQUIRED_SQL
    }


def parse_timestamp(value):
    if value is None or value == '':
        return None
    if not isinstance(value, str):
        raise InvalidEvent('Timestamp must be a string')
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError as error:
        raise InvalidEvent('Invalid ISO 8601 timestamp') from error
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    return timestamp.astimezone(timezone.utc)


def oracle_utc_timestamp(value):
    timestamp = parse_timestamp(value)
    return timestamp.replace(tzinfo=None) if timestamp is not None else None


def object_field(parent, name):
    field = parent.get(name)
    if field is None:
        return {}
    if not isinstance(field, dict):
        raise InvalidEvent(f'{name} must be an object')
    return field


def silence_event_time(status):
    try:
        started_at = parse_timestamp(object_field(status, 'operationState').get('startedAt'))
    except InvalidEvent:
        logger.warning('Ignoring invalid operationState.startedAt')
        return None
    now = datetime.now(timezone.utc)
    if started_at is not None and now - SILENCE_WINDOW < started_at <= now:
        return started_at.astimezone(SILENCE_DB_TIMEZONE).replace(tzinfo=None)
    return None


def application_parameters(app, metadata, identifiers):
    spec = object_field(app, 'spec')
    status = object_field(app, 'status')
    destination = object_field(spec, 'destination')
    source = object_field(spec, 'source')
    health = object_field(status, 'health').get('status')
    if health is not None and not isinstance(health, str):
        raise InvalidEvent('health.status must be a string')

    return dict(
        identifiers,
        app_namespace=destination.get('namespace'),
        app_project=spec.get('project'),
        app_server=destination.get('server'),
        app_path=source.get('path'),
        app_revision=source.get('targetRevision'),
        app_url=source.get('repoURL'),
        app_health=health.lower() if health else None,
        reconciled_at=oracle_utc_timestamp(status.get('reconciledAt')),
        sync_status=object_field(status, 'sync').get('status'),
        created_at=oracle_utc_timestamp(metadata.get('creationTimestamp')),
    )


def process_message(connection, message, scripts):
    if not isinstance(message['value'], dict):
        raise InvalidEvent('Event must be a JSON object')
    result = object_field(message['value'], 'result')
    event_type = result.get('type')
    if not isinstance(event_type, str):
        raise InvalidEvent('Event type must be a string')
    event_type = event_type.upper()
    if event_type not in ('ADDED', 'MODIFIED', 'DELETED'):
        return

    key = message['key']
    argocd_id = key.decode('utf-8') if key else ''
    app = object_field(result, 'application')
    metadata = object_field(app, 'metadata')
    name = metadata.get('name')
    if not argocd_id or not isinstance(name, str) or not name:
        raise InvalidEvent('Missing Argo CD ID or application name')
    identifiers = {'argocd_id': argocd_id, 'app_id': name.lower()}

    if event_type == 'DELETED':
        statements = [('DELETE_ARGOCD_APPS', identifiers)]
    else:
        statements = [('MERGE_ARGOCD_APPS', application_parameters(app, metadata, identifiers))]
        if event_type == 'MODIFIED':
            event_time = silence_event_time(object_field(app, 'status'))
            if event_time is not None:
                statements.append((
                    'INSERT_ARGOCD_SILENCE_EVENTS',
                    {'event_ts': event_time, 'argocd_id': argocd_id, 'app_id': identifiers['app_id']},
                ))
    statements.append(('UPDATE_ARGOCD_CTX', {'argocd_id': argocd_id}))

    try:
        with connection.cursor() as cursor:
            for code, parameters in statements:
                cursor.execute(scripts[code], parameters)
        connection.commit()
    except Exception:
        connection.rollback()
        raise


def consume_events(consumer, connection, scripts):
    for record in consumer:
        try:
            if record.value is None:
                raise InvalidEvent('Empty Kafka value')
            message = {'key': record.key, 'value': json.loads(record.value.decode('utf-8'))}
            process_message(connection, message, scripts)
        except (InvalidEvent, UnicodeDecodeError, json.JSONDecodeError) as error:
            logger.warning(
                'Skipping invalid event %s:%s:%s (%s)',
                record.topic, record.partition, record.offset, error,
            )
        consumer.commit()


def main():
    scripts = get_sql_scripts()
    with oracledb.connect(user=APEX_USER, password=APEX_PASSWORD, dsn=APEX_DSN) as connection:
        consumer = KafkaConsumer(
            *TOPICS,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVER,
            group_id=GROUP_ID,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
        )
        try:
            consume_events(consumer, connection, scripts)
        finally:
            consumer.close()


if __name__ == '__main__':
    main()
