"""Render the checked-in metering SQL for a validated, isolated database."""
import argparse
from pathlib import Path
import re

MIGRATIONS = ('001_init.sql', '002_consumer_coordination.sql', '003_usage_summaries.sql', '004_observer_direct.sql')


def database_name(value):
    if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{0,63}', value):
        raise ValueError('invalid_doris_database')
    return value


def render_sql(sql, database, *, single_be=False):
    database = database_name(database)
    # Checked-in SQL uses single-quoted literals. Preserve them, including
    # topic/group names such as llm-metering-k8s-..., when changing identifiers.
    rendered = re.sub(r"'(?:''|\\.|[^'\\])*'|\bmetering\b",
                      lambda match: database if match.group() == 'metering' else match.group(), sql)
    if single_be:
        rendered = re.sub(rf'^CREATE DATABASE IF NOT EXISTS {database};$',
                          f'CREATE DATABASE IF NOT EXISTS {database}\n'
                          'PROPERTIES ("replication_allocation" = "tag.location.default:1");',
                          rendered, flags=re.MULTILINE)
    return rendered


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('file', type=Path)
    parser.add_argument('--database', default='metering', type=database_name)
    parser.add_argument('--single-be', action='store_true', help='Create a development database with one replica')
    args = parser.parse_args()
    print(render_sql(args.file.read_text(), args.database, single_be=args.single_be), end='')
