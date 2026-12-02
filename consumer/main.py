import json
from datetime import datetime, timedelta, timezone

import oracledb
from kafka import KafkaConsumer
from loki_logging_lib import loki_handler

from settings import (
    APEX_DSN,
    APEX_PASSWORD,
    APEX_USER,
    GROUP_ID,
    KAFKA_BOOTSTRAP_SERVER,
    LOKI_JOB_NAME,
    LOKI_URL,
    TOPICS,
)

logger = loki_handler.setup_logger(loki_url=LOKI_URL, service_name=LOKI_JOB_NAME)

# EVENTTS uses Moscow wall time in the existing Oracle schema.
SILENCE_DB_TIMEZONE = timezone(timedelta(hours=3))
SILENCE_WINDOW = timedelta(minutes=1)
REQUIRED_SQL = {
    'DELETE_ARGOCDAPPS',
    'INSERT_ARGOCDSILENCEEVENTS',
    'MERGE_ARGOCDAPPS',
    'UPDATE_ARGOCD_CTX',
}


class InvalidEvent(ValueError):
    pass


def get_sql_scripts(connection):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT s.CODE, s.SCRIPT
            FROM APP_APEX_MICROSERVICES.V_PYTHON_SQL s
            WHERE s.PROJECT_NAME = 'argocd_events_stream'
            ORDER BY s.ID
            """
        )
        scripts = {code: script if isinstance(script, str) else script.read() for code, script in cursor}

    missing = REQUIRED_SQL - scripts.keys()
    if missing:
        raise RuntimeError(f"Oracle is missing SQL scripts: {', '.join(sorted(missing))}")
    return scripts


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
        appnamespace=destination.get('namespace'),
        appproject=spec.get('project'),
        appserver=destination.get('server'),
        apppath=source.get('path'),
        apprevision=source.get('targetRevision'),
        appurl=source.get('repoURL'),
        ahealth=health.lower() if health else None,
        ats=oracle_utc_timestamp(status.get('reconciledAt')),
        sync_status=object_field(status, 'sync').get('status'),
        created=oracle_utc_timestamp(metadata.get('creationTimestamp')),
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
    aid = key.decode('utf-8') if key else ''
    app = object_field(result, 'application')
    metadata = object_field(app, 'metadata')
    name = metadata.get('name')
    if not aid or not isinstance(name, str) or not name:
        raise InvalidEvent('Missing Argo CD ID or application name')
    identifiers = {'aid': aid, 'appid': name.lower()}

    if event_type == 'DELETED':
        statements = [('DELETE_ARGOCDAPPS', identifiers)]
    else:
        statements = [('MERGE_ARGOCDAPPS', application_parameters(app, metadata, identifiers))]
        if event_type == 'MODIFIED':
            event_time = silence_event_time(object_field(app, 'status'))
            if event_time is not None:
                statements.append((
                    'INSERT_ARGOCDSILENCEEVENTS',
                    {'eventts': event_time, 'argoid': aid, 'appid': identifiers['appid']},
                ))
    statements.append(('UPDATE_ARGOCD_CTX', {'aid': aid}))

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
    with oracledb.connect(user=APEX_USER, password=APEX_PASSWORD, dsn=APEX_DSN) as connection:
        scripts = get_sql_scripts(connection)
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
