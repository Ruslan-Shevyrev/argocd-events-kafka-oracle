import logging
import sys


def setup_logger(service_name):
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s %(levelname)s %(name)s: %(message)s',
        stream=sys.stdout,
    )
    return logging.getLogger(service_name)
