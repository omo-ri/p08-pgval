"""Formats shared by the offline validators."""
from datetime import datetime, timedelta
import json
import math
from pathlib import Path

EPOCH = datetime(1970, 1, 1)
FORMAT = '%Y-%m-%dT%H:%M:%S.%f'


def _finite_float(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f'non-finite JSON number: {value}')
    return number


def _decode(text):
    return json.loads(text, parse_float=_finite_float, parse_constant=_finite_float)


def read(path):
    return _decode(Path(path).read_text(encoding='utf-8'))


def read_records(path, key_field='page'):
    """Read JSON arrays, JSONL values or Kafka console producer key<TAB>value."""
    text = Path(path).read_text(encoding='utf-8')
    if text.lstrip().startswith('['):
        rows = _decode(text)
    else:
        rows = []
        for number, line in enumerate(text.splitlines(), 1):
            if not line.strip():
                continue
            try:
                if '\t' in line and not line.lstrip().startswith('{'):
                    key, value = line.split('\t', 1)
                    row = _decode(value)
                    kafka_key = _decode(key)
                    if type(kafka_key) is not type(row[key_field]) or kafka_key != row[key_field]:
                        raise ValueError(f'Kafka key differs from {key_field}')
                else:
                    row = _decode(line)
                rows.append(row)
            except (ValueError, KeyError, TypeError) as error:
                raise ValueError(f'{path}:{number}: {error}') from error
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError(f'{path}: expected records to be JSON objects')
    return rows


def timestamp(value):
    if type(value) is int:
        return value
    if not isinstance(value, str):
        raise ValueError('timestamp must be integer milliseconds or an ISO date string')
    # Upstream Jackson format has no timezone; the harness uses UTC.
    delta = datetime.strptime(value, FORMAT) - EPOCH
    return delta.days * 86400000 + delta.seconds * 1000 + delta.microseconds // 1000


def formatted(value):
    return (EPOCH + timedelta(milliseconds=value)).isoformat(timespec='milliseconds')
