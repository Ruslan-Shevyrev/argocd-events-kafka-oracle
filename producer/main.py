import time

import oracledb
import requests
from kafka import KafkaProducer
from loki_logging_lib import loki_handler

from settings import (
    APEX_DSN,
    APEX_PASSWORD,
    APEX_USER,
    ARGO_TIMEOUT,
    ARGOID,
    KAFKA_BOOTSTRAP_SERVER,
    LOKI_JOB_NAME,
    LOKI_URL,
    TOPIC,
)

logger = loki_handler.setup_logger(LOKI_URL, LOKI_JOB_NAME)
RECONNECT_DELAY = 5


def get_argocd_parameters():
    with oracledb.connect(user=APEX_USER, password=APEX_PASSWORD, dsn=APEX_DSN) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT s.SCRIPT
                FROM APP_APEX_MICROSERVICES.V_PYTHON_SQL s
                WHERE s.PROJECT_NAME = 'argocd_events_stream'
                    AND s.CODE = 'SELECT_ARGOCD_PARAMETERS'
                """
            )
            script_row = cursor.fetchone()
            if script_row is None:
                raise RuntimeError('Oracle is missing SELECT_ARGOCD_PARAMETERS')
            script = script_row[0]
            cursor.execute(script if isinstance(script, str) else script.read(), argoid=ARGOID)
            parameters = cursor.fetchone()

    if parameters is None or not all(parameters):
        raise RuntimeError(f'URL or access token missing for ARGOID={ARGOID}')
    return parameters


def forward_events(session, producer, url, token):
    key = str(ARGOID).encode('utf-8')
    while True:
        try:
            with session.get(
                url,
                stream=True,
                headers={'Authorization': f'Bearer {token}'},
                timeout=ARGO_TIMEOUT,
            ) as response:
                response.raise_for_status()
                for line in response.iter_lines():
                    if line:
                        producer.send(TOPIC, key=key, value=line).get()
        except requests.RequestException as error:
            logger.warning('Argo CD stream failed (%s)', error.__class__.__name__)
        logger.info('Reconnecting to Argo CD in %s seconds', RECONNECT_DELAY)
        time.sleep(RECONNECT_DELAY)


def main():
    url, token = get_argocd_parameters()
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVER,
        acks='all',
        retries=3,
        max_in_flight_requests_per_connection=1,
    )
    try:
        with requests.Session() as session:
            forward_events(session, producer, url, token)
    finally:
        producer.close()


if __name__ == '__main__':
    main()
