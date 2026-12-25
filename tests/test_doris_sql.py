import sys
from pathlib import Path
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from render_doris_sql import MIGRATIONS, render_sql


class DorisSQLTests(unittest.TestCase):
    def test_usage_effective_upgrade_matches_fresh_install(self):
        root = Path(__file__).resolve().parents[1] / 'migrations/doris'
        init = (root / 'metering/001_init.sql').read_text()
        upgrade = (root / 'upgrades/005_usage_effective.sql').read_text()
        definition = init.split('CREATE VIEW IF NOT EXISTS metering.usage_effective', 1)[1]
        self.assertEqual(upgrade, 'ALTER VIEW metering.usage_effective' + definition)

    def test_request_body_upgrade_matches_fresh_install(self):
        root = Path(__file__).resolve().parents[1] / 'migrations/doris'
        init = (root / 'metering/001_init.sql').read_text()
        column = next(line.strip().rstrip(',') for line in init.splitlines()
                      if line.startswith('    request_body MAP'))
        upgrade = (root / 'upgrades/007_request_body_column.sql').read_text()
        self.assertIn('ADD COLUMN ' + column + ' AFTER request_model;', upgrade)
        definition = init.split('CREATE VIEW IF NOT EXISTS metering.event_details', 1)[1].split(
            '\n\n-- 请求诊断视图', 1)[0]
        upgrade = (root / 'upgrades/008_request_body_event_details.sql').read_text()
        self.assertEqual(upgrade, 'ALTER VIEW metering.event_details' + definition + '\n')
        self.assertNotIn('request_body', (root / 'metering/003_usage_summaries.sql').read_text())

    def test_summary_upgrade_matches_fresh_install(self):
        root = Path(__file__).resolve().parents[1] / 'migrations/doris'
        init = (root / 'metering/003_usage_summaries.sql').read_text()
        upgrade = (root / 'upgrades/009_usage_summary_names.sql').read_text()
        views = init[init.index('CREATE MATERIALIZED VIEW'):init.index('CREATE TABLE')]
        self.assertEqual(upgrade[upgrade.index('CREATE MATERIALIZED VIEW'):].strip(), views.strip())

    def test_hourly_upgrade_matches_fresh_install(self):
        root = Path(__file__).resolve().parents[1] / 'migrations/doris'
        init = (root / 'metering/003_usage_summaries.sql').read_text()
        upgrade = (root / 'upgrades/010_usage_hourly.sql').read_text()
        self.assertEqual(init[init.index('-- 小时汇总'):init.index('-- 请求小时汇总')].rstrip() + '\n', upgrade[upgrade.index('-- 小时汇总'):])
        self.assertIn('CREATE MATERIALIZED VIEW IF NOT EXISTS metering.usage_hourly_mv', upgrade)
        self.assertIn('CREATE VIEW IF NOT EXISTS metering.usage_hourly', upgrade)
        self.assertNotIn('DROP ', upgrade)

    def test_request_hourly_upgrade_matches_fresh_install(self):
        root = Path(__file__).resolve().parents[1] / 'migrations/doris'
        init = (root / 'metering/003_usage_summaries.sql').read_text()
        upgrade = (root / 'upgrades/011_request_hourly.sql').read_text()
        request = init[init.index('CREATE VIEW IF NOT EXISTS metering.request_statistics'):].split(';', 1)[0]
        self.assertIn(request.replace('CREATE VIEW IF NOT EXISTS', 'ALTER VIEW') + ';', upgrade)
        self.assertEqual(init[init.index('-- 请求小时汇总'):init.index('-- 实时小时统计')].rstrip() + '\n', upgrade[upgrade.index('-- 请求小时汇总'):])
        for name in ('usage_hourly_mv', 'request_hourly_mv'):
            group = init.split('CREATE MATERIALIZED VIEW IF NOT EXISTS metering.' + name)[1].split(';', 1)[0].split('GROUP BY')[1]
            for field in ('api_key_id', 'customer_id', 'provider_id', 'user_id'):
                self.assertIn(field, group)

    def test_realtime_upgrade_matches_fresh_install(self):
        root = Path(__file__).resolve().parents[1] / 'migrations/doris'
        init = (root / 'metering/003_usage_summaries.sql').read_text()
        upgrade = (root / 'upgrades/012_hourly_realtime.sql').read_text()
        self.assertEqual(init[init.index('-- 实时小时统计'):], upgrade[upgrade.index('-- 实时小时统计'):])
        for base in ('usage_hourly', 'request_hourly'):
            def columns(name):
                return init.split('CREATE VIEW IF NOT EXISTS metering.' + name + ' (')[1].split(') AS')[0]
            for suffix in ('_realtime', '_all'):
                self.assertEqual(columns(base), columns(base + suffix))

    def test_single_be_render_only_sets_database_replica_policy(self):
        root = Path(__file__).resolve().parents[1] / 'migrations/doris/metering'
        for name in MIGRATIONS:
            sql = (root / name).read_text()
            production = render_sql(sql, 'metering_isolated')
            development = render_sql(sql, 'metering_isolated', single_be=True)
            self.assertNotIn('replication_', production)
            if name == '001_init.sql':
                create = 'CREATE DATABASE IF NOT EXISTS metering_isolated'
                self.assertEqual(development, production.replace(
                    create + ';', create + '\nPROPERTIES ("replication_allocation" = "tag.location.default:1");'))
            else:
                self.assertEqual(development, production)
            self.assertEqual(render_sql(development, 'metering_isolated', single_be=True), development)

    def test_database_render_preserves_literal_topic_and_escaped_quotes(self):
        sql = ("CREATE DATABASE metering; SELECT * FROM `metering`.events_raw "
               "WHERE kafka_topic='llm-metering-k8s-123' AND group_id='metering' "
               "AND reason='it''s metering' AND source_id='it\\'s metering';")
        result = render_sql(sql, 'metering_isolated')
        self.assertIn('CREATE DATABASE metering_isolated;', result)
        self.assertIn('`metering_isolated`.events_raw', result)
        self.assertEqual(result.split('WHERE', 1)[1], sql.split('WHERE', 1)[1])

    def test_database_identifier_and_every_initialization_reference(self):
        root = Path(__file__).resolve().parents[1]
        for path in (root / 'migrations/doris/metering').glob('*.sql'):
            rendered = render_sql(path.read_text(), 'metering_isolated_123')
            self.assertNotIn('metering.', rendered)
            self.assertNotIn('application_id', rendered)
        for name in ('', 'x;drop database metering', 'a.b', 'x`', 'x-y', '1name', 'a' * 65):
            with self.assertRaises(ValueError):
                render_sql('SELECT * FROM metering.events_raw', name)
