"""Read the repository's annotated Doris DDL; emit a validated data dictionary.

The parser intentionally supports the checked-in format (one column per line),
not arbitrary user SQL. Document generation reads metadata only, never records.
"""
import argparse
from collections import OrderedDict
from pathlib import Path
import re
import subprocess
import sys

from render_doris_sql import MIGRATIONS, database_name

ROOT = Path(__file__).resolve().parents[1]
DDL = ROOT / 'migrations/doris/metering'
INITIALIZATIONS = MIGRATIONS
SQL_STRING = r"'((?:''|\\.|[^'\\])*)'"

# Purpose lives in each CREATE TABLE COMMENT. These notes describe ownership,
# dependencies and current implementation status without inventing DB FKs.
NOTES = {
    'observer_ingest_rejections': ('Observer', '运维诊断', '一条来源卷记录和摘要',
                                   '按北京时间落盘日期 record_date 动态日分区，按 observer_source_id 分 8 桶。Doris 按动态分区起点 -400 天淘汰旧分区',
                                   '已实现', '保留拒绝原因及摘要。'),
    'observer_batch_receipts': ('Observer', '本地积压恢复及回收', '一个持久卷上已确定范围的批次',
                               '按来源卷分 4 桶，长期保留', '已实现', '确认批次的原始事件或拒绝记录、冲突标记及日期通知已可见。'),
    'events_raw': ('Consumer 或直写 Observer', '冲突核验、明细视图、统计投影', '一个事件的一种内容版本',
                   '北京时间请求日期动态分区，保留前 12 个完整月加当月，由 Worker 按月首清理；按观察 ID 分 16 桶',
                   '已实现', '开始事件与结果事件共用 observation_id。Unique Key 使重复写入相同内容时只保留一份。内容不同的版本通过 payload_hash 区分。'
                   '两种投递模式均将 ingested_at 写为批次冻结时间。Kafka 模式填写 Kafka 坐标，直写模式填写 Observer 来源卷和本地记录 ID。'
                   '启用请求正文字段选择后，request_started 中选中的字段保存为 request_body，并随规范事件保存在 event_json。无有效项的事件及添加该列前的历史行的 request_body 为 NULL。'),
    'request_conflict_ids': ('Consumer 或直写 Observer 批次处理及 Consumer 补偿巡检', 'requests、request_statistics、usage_effective', '一个存在冲突的观察请求',
                             '按观察 ID 分 16 桶；长期保留，当前不自动清理', '已实现',
                             '原始冲突证据过期后仍隔离请求，防止剩余变体重新进入有效统计。'),
    'ingest_rejections': ('Consumer', '运维诊断及消费核验', '一个 Kafka 坐标和原始内容摘要',
                         '按北京时间 Kafka 消息日期动态日分区，按 topic/分区分 8 桶。Worker 按月首清理，保留前 12 个完整月加当月', '已实现',
                         '对于确定不合法的消息，Consumer 必须先确认诊断记录已写入，才能跳过该消息；未知 schema 会暂停分区，不按普通拒收跳过。原始消息不落库。'),
    'summary_dirty_notifications': ('Consumer、直写 Observer、初始化任务', 'usage-worker', '某日期的一条幂等重算通知',
                                    '按日期/通知 ID 分 4 桶；独立于原始分区保留，当前不自动清理', '已实现',
                                    '新增事件、冲突、初始化或修复触发重算。通知不是用量增量，也不是已消费布尔位；Worker 仅确认成功任务捕获的通知集合。'),
    'consumer_batch_receipts': ('拥有对应分区的 Consumer', 'Consumer 恢复、水位巡检及汇总覆盖核验', '一个 Kafka 批次及其对应的通知集合',
                               '按 topic/分区分 4 桶；当前不自动清理', '已实现',
                               '原始/拒收、冲突、日期通知和本凭据全部确认可见后才提交 Kafka offset。凭据可能领先于提交，MAX(next_offset) 不能证明连续覆盖。'),
    'consumer_partition_origins': ('Consumer 分区初始化或显式接管', 'Consumer 恢复及连续水位巡检', '一个消费组在某个分区的可信起点',
                                  '按 topic/分区分 4 桶；独立保留，当前不自动清理', '已实现',
                                  '新组登记最早可用位置，已有组缺可信起点需显式接管；保留多份不兼容起点并阻塞处理，不做最后写入覆盖。'),
    'consumer_partition_gaps': ('Consumer', 'Consumer 恢复、运维及覆盖核验', '一个消费组在某个分区的缺口区间',
                               '按 topic/分区分 4 桶；独立保留，当前不自动清理', '已实现',
                               '记录例如 Kafka 保留期导致的缺口。默认暂停，显式恢复位置必须符合恢复约定；恢复后仍保留历史缺口证据。'),
    'event_conflicts': ('逻辑视图，无独立写入', 'event_details、冲突诊断', '同一观察请求和事件 ID 的冲突组',
                        '跨全部在线日期分区查询，无物理存储', '已实现',
                        '按观察请求和事件 ID 分组，只返回内容变体行数大于 1 的事件，并列出摘要。'),
    'event_details': ('逻辑视图，无独立写入', '明细查询、requests', '一条内容无冲突的事件',
                      '无物理存储，继承基础表在线范围', '已实现',
                      '直接从 events_raw 排除同事件内容冲突并投影业务字段，按网关时间事实派生 TTFT/TPOT；请求级冲突还需通过 requests 判断。'),
    'requests': ('逻辑视图，无独立写入', '请求诊断', '一个观察请求，跨在线日期聚合',
                 '无物理存储，查询会涉及全部在线日期证据', '已实现',
                 '合并开始/结果事件并检查内容、开始时间、日期、归属及持久冲突标记。它保留冲突行，通过 has_conflict 标识；冲突行的聚合归属不能作为可信归属使用。'),
    'usage_effective': ('逻辑视图，无独立写入', '用量明细查询、usage_hourly_mv、usage_hourly_realtime、usage_daily_mv', '一条未命中持久冲突标记的结果事件',
                        '无物理存储，继承基础表在线范围', '已实现',
                        '从 events_raw 选取输入与输出 token 均非 NULL 的 usage_observed 事件，保留零值，再按 request_conflict_ids 排除已标记的观察。'
                        '符合条件的响应即使缺少结束标记也会入选。存在冲突的响应在标记写入前可能暂时可见。'),
    'request_statistics': ('逻辑视图，无独立写入', '请求诊断、request_hourly_mv、request_hourly_realtime', '日期加观察请求 ID', '继承原始日分区范围', '已实现',
                           '按日期和 observation_id 合并开始与结果事件，保留未知归属。输入和输出 token 及其来源均取结果事件。'
                           'statistics_usage_eligible 和 has_conflict 用于请求诊断。'
                           '当前日汇总通过 usage_effective 按持久冲突标记排除响应。'),
    'usage_hourly_realtime': ('查询时计算', 'usage_hourly_all、实时用量查询', '北京时间整点加十二个用量维度',
                              '仅北京时间当天，无物理存储', '已实现', '按 HOUR 发布边界聚合 usage_effective 中未汇总的小时'),
    'request_hourly_realtime': ('查询时计算', 'request_hourly_all、实时请求查询', '北京时间整点、归属、模型及响应状态',
                                '仅北京时间当天，无物理存储', '已实现', '按 REQ_HOUR 发布边界聚合 request_statistics 中未汇总的无冲突请求'),
    'usage_hourly_all': ('查询时计算', '小时用量趋势及当天累计查询', '北京时间整点加十二个用量维度',
                         '已发布的小时及当天实时部分，无物理存储', '已实现', '合并 usage_hourly 和 usage_hourly_realtime，查询当天时按 request_date 筛选'),
    'request_hourly_all': ('查询时计算', '小时请求和错误趋势查询', '北京时间整点、归属、模型及响应状态',
                           '已发布的小时及当天实时部分，无物理存储', '已实现', '合并 request_hourly 和 request_hourly_realtime，查询当天时按 request_date 筛选'),
    'request_hourly_mv': ('usage-worker 每小时刷新', 'request_hourly', '北京时间整点、归属、模型及响应状态',
                          '按 request_date 日分区，按 customer_id、api_key_id、service_id 分 8 桶', '已实现，生产验收待完成',
                          '按请求开始时间统计无冲突观察。缺少结果、状态码或 Token 用量仍计入请求数。'),
    'request_hourly': ('逻辑视图，无独立写入', '请求和错误趋势查询、request_hourly_all', '北京时间整点、归属、模型及响应状态',
                       '继承请求小时物化视图的日分区范围', '已实现', '仅展示 REQ_HOUR 状态成功且早于 coverage_end 的小时'),
    'usage_hourly_mv': ('usage-worker 每小时刷新', 'usage_hourly', '北京时间整点加十二个统计维度',
                        '按 request_date 日分区，按 customer_id、api_key_id、service_id 分 8 桶，随日视图同步过期',
                        '已实现，生产验收待完成', '按请求开始小时汇总有效用量。底层分区可能包含尚未结束的小时。'),
    'usage_hourly': ('逻辑视图，无独立写入', '小时统计查询、usage_hourly_all', '北京时间整点加十二个统计维度',
                     '继承小时物化视图的日分区范围', '已实现', '仅展示 HOUR 状态成功且早于 coverage_end 的小时。'),
    'usage_daily_mv': ('usage-worker 显式刷新', '日统计查询、usage_monthly_mv', '北京时间日期加十二个统计维度',
                       '按 request_date 日分区，按 customer_id、api_key_id、service_id 分 8 桶，保留前 12 个完整北京时间月加当月',
                       '已实现，生产验收待完成',
                       '仅刷新已结束日期。每条 usage_effective 记录为 usage_record_count 贡献 1，只有开始事件或缺失有效用量时不生成分组。'
                       'model 取 response_model，缺失为 NULL。usage_source 取 input_tokens_source。三个名称均参与分组，未知保持 NULL。'
                       '公共统计含未知客户。客户/API Key 报表过滤未知归属，服务及供应商按已知 ID 查询。'),
    'usage_monthly_mv': ('usage-worker 在日成功后刷新', '月统计查询', '北京时间月首加十二个统计维度',
                         '按 request_month 自然月分区，按 customer_id、api_key_id、service_id 分 8 桶，随日视图同步过期',
                         '已实现，生产验收待完成',
                         '按月首和相同十二个维度累加日物化视图的指标，当前月累计到昨日。三个名称与对应 ID 一起参与分组。'),
    'summary_mv_refresh_runs': ('usage-worker', '任务恢复及通知确认', '统计期加刷新 UUID', '按 period_type 分 4 桶，独立于原始分区保留', '已实现', '提交前持久化恢复信息，成功须匹配 Doris 任务 ID 及完成分区。'),
    'summary_mv_refresh_inputs': ('usage-worker', '通知确认', '日期加刷新 UUID 加通知 ID', '按 stat_date 分 4 桶，独立于原始分区保留', '已实现', '仅当任务状态为 SUCCEEDED 时，才确认该任务读取的通知。新通知留给下轮。'),
    'summary_mv_refresh_state': ('usage-worker', '查询覆盖和任务状态', '统计期', '按 period_type 分 4 桶，保留最新成功版本、覆盖范围和月依赖的日版本', '已实现', '分别记录覆盖缺口、待生成、过期和刷新成功的空结果。成功的空结果表示该期没有符合对应口径的记录。')
}

VIEW_PURPOSES = {
    'event_conflicts': '列出同一观察中内容有冲突的事件及其摘要',
    'event_details': '查看各事件的业务字段及响应耗时',
    'requests': '跨日期合并开始和结果事件，按请求排查冲突',
    'usage_effective': '输入与输出 token 均已知的响应用量明细',
    'request_statistics': '按北京时间的请求日期检查用量来源和冲突',
}


def statements(source):
    """Split trusted SQL while preserving quoted semicolons and query text."""
    parts, quote, i = [], None, 0
    while i < len(source):
        char = source[i]
        if quote:
            parts.append(char)
            if char == '\\' and i + 1 < len(source):
                i += 1
                parts.append(source[i])
            elif char == quote:
                if i + 1 < len(source) and source[i + 1] == quote:
                    i += 1
                    parts.append(source[i])
                else:
                    quote = None
        elif source.startswith('--', i):
            end = source.find('\n', i)
            i = len(source) if end < 0 else end
            parts.append('\n')
            continue
        elif char in "'\"`":
            quote = char
            parts.append(char)
        elif char == ';':
            if ''.join(parts).strip():
                yield ''.join(parts).strip()
            parts = []
        else:
            parts.append(char)
        i += 1
    if quote:
        raise ValueError('unterminated SQL string')
    if ''.join(parts).strip():
        yield ''.join(parts).strip()


def quoted_value(value):
    return value.replace("''", "'").replace('\\\\', '\\').replace("\\'", "'")


def parse_relation(statement, filename):
    match = re.match(r'CREATE (?:OR REPLACE )?(TABLE|MATERIALIZED VIEW|VIEW) (?:IF NOT EXISTS )?metering\.(\w+) \(\n(.*?)\n\)(.*)$', statement, re.S)
    if not match:
        raise ValueError('unannotated or unsupported relation in ' + filename)
    kind, name, body, tail = match.groups()
    columns = []
    for line in body.splitlines():
        line = line.strip().removesuffix(',')
        column = re.fullmatch(r'(\w+) (?:(.+?) (NOT NULL|NULL)(?: DEFAULT (.+?))? )?COMMENT ' + SQL_STRING, line)
        if not column:
            raise ValueError('missing column comment: ' + name + ': ' + line)
        col, typ, nullable, default, comment = column.groups()
        if not comment.strip() or (kind == 'TABLE') != (typ is not None):
            raise ValueError('invalid annotated column: ' + name + '.' + col)
        columns.append(dict(name=col, type=typ, nullable=nullable == 'NULL',
                            default=default, comment=quoted_value(comment)))
    if len({c['name'] for c in columns}) != len(columns):
        raise ValueError('duplicate column in ' + name)
    relation = dict(name=name, kind=kind, columns=columns, source=filename)
    if kind == 'TABLE':
        keys = re.search(r'UNIQUE KEY\(([^)]+)\)', tail)
        purpose = re.search(r'\bCOMMENT ' + SQL_STRING, tail)
        if not keys or not purpose or not purpose.group(1).strip():
            raise ValueError('missing table key or comment: ' + name)
        relation.update(keys=[v.strip() for v in keys.group(1).split(',')],
                        purpose=quoted_value(purpose.group(1)))
    elif kind == 'MATERIALIZED VIEW':
        purpose = re.search(r'\bCOMMENT ' + SQL_STRING, tail)
        if not purpose or ' AS\n' not in tail:
            raise ValueError('missing materialized view comment/query: ' + name)
        relation.update(keys=[], query=tail.rsplit(' AS\n', 1)[1], purpose=quoted_value(purpose.group(1)))
    else:
        if not tail.startswith(' AS\n'):
            raise ValueError('missing view query: ' + name)
        relation.update(keys=[], query=tail[len(' AS\n'):], purpose=VIEW_PURPOSES.get(name, NOTES[name][5]))
    return relation


def schema(directory=DDL):
    relations = OrderedDict()
    if {p.name for p in directory.glob('*.sql')} != set(INITIALIZATIONS):
        raise ValueError('initialization file inventory drift')
    for filename in INITIALIZATIONS:
        for statement in statements((directory / filename).read_text()):
            if re.match(r'CREATE (?:OR REPLACE )?(?:TABLE|MATERIALIZED VIEW|VIEW) ', statement):
                relation = parse_relation(statement, filename)
                previous = relations.get(relation['name'])
                if previous:
                    raise ValueError('duplicate relation definition: ' + relation['name'])
                relations[relation['name']] = relation
    if set(relations) != set(NOTES):
        raise ValueError('relation purpose inventory drift')
    return OrderedDict((name, relation) for kind in ('TABLE', 'VIEW', 'MATERIALIZED VIEW')
                       for name, relation in relations.items() if relation['kind'] == kind)


def live_columns(database):
    database = database_name(database)
    query = ("SELECT table_name,column_name,column_type,is_nullable,COALESCE(column_comment,'') "
             "FROM information_schema.columns WHERE table_schema='" + database +
             "' ORDER BY table_name,ordinal_position;")
    command = ['docker', 'compose', '-f', str(ROOT / 'deploy/local/compose.yaml'), 'exec', '-T',
               'doris', 'mysql', '-uroot', '-h127.0.0.1', '-P9030', '--default-character-set=utf8mb4',
               '--batch', '--raw', '--skip-column-names', '-e', query]
    raw = subprocess.check_output(command, text=True, cwd=ROOT)
    result = {}
    for line in raw.splitlines():
        table, name, typ, nullable, comment = line.split('\t')
        result.setdefault(table, []).append(dict(name=name, type=typ, nullable=nullable == 'YES', comment=comment))
    return result


def normal_type(typ):
    typ = typ.upper().replace('DECIMALV3', 'DECIMAL')
    typ = re.sub(r'\bTINYINT\(1\)', 'BOOLEAN', typ)
    typ = re.sub(r'\b(BIGINT|SMALLINT|TINYINT|INT)\(\d+\)', r'\1', typ)
    return re.sub(r'\s+', '', typ)


def validate_calendar(ddls):
    for table in ('events_raw', 'ingest_rejections'):
        if not re.search(r'"dynamic_partition\.time_zone"\s*=\s*"Asia/Shanghai"', ddls.get(table, '')):
            raise ValueError('live business calendar differs from Asia/Shanghai: ' + table)


def live_calendar(database):
    database = database_name(database)
    ddls = {}
    for table in ('events_raw', 'ingest_rejections'):
        command = ['docker', 'compose', '-f', str(ROOT / 'deploy/local/compose.yaml'), 'exec', '-T',
                   'doris', 'mysql', '-uroot', '-h127.0.0.1', '-P9030', '--batch', '--raw',
                   '--skip-column-names', '-e', 'SHOW CREATE TABLE ' + database + '.' + table + ';']
        ddls[table] = subprocess.check_output(command, text=True, cwd=ROOT)
    validate_calendar(ddls)


def validate_live(relations, live):
    if set(relations) != set(live):
        raise ValueError('live relation inventory does not match current model')
    for name, relation in relations.items():
        expected, actual = relation['columns'], live[name]
        if [(c['name'], c['comment']) for c in expected] != [(c['name'], c['comment']) for c in actual]:
            raise ValueError('live column/comment drift: ' + name)
        if relation['kind'] == 'TABLE':
            if [(normal_type(c['type']), c['nullable']) for c in expected] != [(normal_type(c['type']), c['nullable']) for c in actual]:
                raise ValueError('live column type/nullability drift: ' + name)


def cell(value):
    return str(value).replace('|', '&#124;').replace('\n', '<br>')


def document(relations, live):
    validate_live(relations, live)
    table_count = sum(r['kind'] == 'TABLE' for r in relations.values())
    table_columns = sum(len(r['columns']) for r in relations.values() if r['kind'] == 'TABLE')
    view_count = sum(r['kind'] == 'VIEW' for r in relations.values())
    mv_count = sum(r['kind'] == 'MATERIALIZED VIEW' for r in relations.values())
    view_columns = sum(len(r['columns']) for r in relations.values() if r['kind'] == 'VIEW')
    out = ['# Doris 数据库表与字段说明', '',
           '查单次请求时先看 `requests`，排查事件内容时看 `event_details` 和 `event_conflicts`。核对小时、日、月用量请从 `usage_effective` 入手，再对照 `usage_hourly`、`usage_daily_mv` 和 `usage_monthly_mv`。', '',
           f'本手册列出 {table_count} 张实体表（{table_columns} 个字段）、{view_count} 个逻辑视图（{view_columns} 个字段）和 {mv_count} 个异步物化视图。实体表的类型和键来自初始化 SQL，视图的字段类型和可空性以 Doris 4.1.3 元数据为准。文档统一了整数显示宽度和 DECIMALV3 的写法。', '',
           '本地 Consumer 和直写模式下的 Observer 均可写入 `metering_development`。新库与已有库的操作步骤见[初始化与文档再生成](#初始化与文档再生成)。', '',
           '## 使用口径', '',
           '- **请求数**按 `observation_id` 去重。一次观察可能同时产生 `request_started` 和 `usage_observed`，按事件行数统计会重复计数。`logical_request_id` 来自客户端，允许缺失或重复。`x_request_id` 是网关看到的 X-Request-Id。',
           '- **用量**以响应为准。`NULL` 表示未知，`0` 表示已知为零。输入总量已包含缓存用量，输出总量已包含推理用量。请求开始时的输入估算仅供诊断，小时、日、月用量汇总使用 `usage_effective`。',
           '- **采集范围**由 Wasm 的 `accepted_request_hosts` 决定。Host 无效或未匹配时不产生事件。Observer 和 Consumer 不再按服务或 Host 筛选，已有诊断记录保持原样。',
           '- **归属**按请求保存，历史数据不回填。服务和客户可分别配置 HTTP/HTTPS 查询。未配置对应 URI 时，服务取本地入口身份（`local`），客户取可信认证结果（`auth`）。已配置查询但无可用结果时，该侧归属字段为 `NULL`。',
           '- **缓存**默认保留成功结果 30 分钟。遇到瞬时故障时最多再用 15 分钟，状态仍为 `mapped`。明确的错误会使旧值失效。观察取消时保留已返回的结果。其余查询到原截止时间再检查旧值，无法复用时记为 `lookup_timeout`。迟到结果不会改写事件。',
           '- **时间**按北京时间划分业务日期。`*_at_ms` 是 Unix 毫秒时间戳，无需加 8 小时。`*_elapsed_us` 从网关收到请求头开始计时，单位为微秒。视图计算的 `ttft_ms` 和 `tpot_ms` 以毫秒为单位。`DATETIME(3)` 记录北京时间的审计时间。',
           '- **消费进度**只能在同一 topic 的同一分区内比较。区间包含 first 和 last，不含 next。Doris 依靠 Unique Key 去重。表间关联由应用维护，未声明外键。协调表不提供数据库锁或 Kafka 与 Doris 之间的分布式事务。',
           '- **汇总**由 `usage-worker` 每小时刷新请求和用量的小时统计，每日刷新日、月用量并修正历史小时统计。它也负责任务恢复和按自然月清理。统计 HTTP API 尚未实现，生产环境仍需单独验收。', '',
           '## 表与视图总览', '', '| 名称 | 类型 | 作用 | 实现状态 |', '| --- | --- | --- | --- |']
    for name, relation in relations.items():
        out.append('| [' + name + '](#' + name + ') | ' + ('实体表' if relation['kind'] == 'TABLE' else ('异步物化视图' if relation['kind'] == 'MATERIALIZED VIEW' else '逻辑视图')) + ' | ' + cell(relation['purpose']) + ' | ' + NOTES[name][4] + ' |')
    out.extend(['', '## 数据流与逻辑关联', '', '```mermaid', 'flowchart TD',
                '  Observer -- Kafka 投递 --> Kafka', '  Kafka --> Consumer',
                '  Observer -- Doris 直写 --> events_raw', '  Observer --> observer_ingest_rejections',
                '  Observer --> request_conflict_ids',
                '  Observer --> summary_dirty_notifications', '  Observer --> observer_batch_receipts', '  Consumer --> events_raw', '  Consumer --> ingest_rejections',
                '  Consumer --> request_conflict_ids', '  Consumer --> summary_dirty_notifications',
                '  Consumer --> consumer_batch_receipts', '  Consumer --> consumer_partition_origins',
                '  Consumer --> consumer_partition_gaps', '  events_raw --> event_conflicts',
                '  events_raw --> event_details', '  event_conflicts -. 排除同事件冲突 .-> event_details',
                '  events_raw --> requests', '  request_conflict_ids --> requests', '  event_details --> requests',
                '  events_raw --> usage_effective', '  request_conflict_ids --> usage_effective',
                '  events_raw --> request_statistics', '  request_conflict_ids --> request_statistics',
                '  request_statistics --> request_hourly_mv', '  request_hourly_mv --> request_hourly', '  summary_mv_refresh_state --> request_hourly',
                '  usage_effective --> usage_hourly_mv', '  usage_hourly_mv --> usage_hourly', '  summary_mv_refresh_state --> usage_hourly',
                '  usage_effective --> usage_hourly_realtime', '  summary_mv_refresh_state --> usage_hourly_realtime',
                '  request_statistics --> request_hourly_realtime', '  summary_mv_refresh_state --> request_hourly_realtime',
                '  usage_hourly --> usage_hourly_all', '  usage_hourly_realtime --> usage_hourly_all',
                '  request_hourly --> request_hourly_all', '  request_hourly_realtime --> request_hourly_all',
                '  usage_effective --> usage_daily_mv', '  usage_daily_mv --> usage_monthly_mv',
                '  summary_dirty_notifications --> summary_mv_refresh_inputs',
                '  summary_mv_refresh_inputs --> summary_mv_refresh_runs',
                '  summary_mv_refresh_runs --> summary_mv_refresh_state', '```', '',
                '两种投递模式都按原始或拒收记录、冲突标记、日期通知、批次凭据的顺序写入，并确认可见。凭据可见后，Consumer 提交 Kafka offset，直写 Observer 回收 SQLite 积压。usage-worker 独立刷新并核验汇总。', ''])
    for name, relation in relations.items():
        writer, reader, grain, retention, state, detail = NOTES[name]
        out.extend(['## ' + name, '', '**作用：** ' + relation['purpose'] + '。', '', detail, '',
                    '| 属性 | 说明 |', '| --- | --- |',
                    '| 类型 | ' + ('实体表，Unique Key Merge-on-Write' if relation['kind'] == 'TABLE' else ('异步物化视图，手动分区刷新' if relation['kind'] == 'MATERIALIZED VIEW' else '逻辑视图，无物理数据副本')) + ' |',
                    '| 写入者 | ' + writer + ' |', '| 读取者 | ' + reader + ' |',
                    '| 数据粒度 | ' + grain + ' |', '| 唯一键 | ' + (', '.join(relation['keys']) or '无独立唯一键') + ' |',
                    '| 分区、分桶及保留 | ' + retention + ' |', '| 实现状态 | ' + state + ' |',
                    '| 定义来源 | [' + relation['source'] + '](../migrations/doris/metering/' + relation['source'] + ') |', '',
                    '| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |', '| --- | --- | --- | --- | --- | --- |'])
        for col, compiled in zip(relation['columns'], live[name]):
            is_table = relation['kind'] == 'TABLE'
            typ = col['type'] if is_table else normal_type(compiled['type'])
            nullable = col['nullable'] if is_table else compiled['nullable']
            default = (col['default'] or '未声明') if is_table else '—（派生）'
            key = '唯一键' if col['name'] in relation['keys'] else '—'
            out.append('| ' + ' | '.join(cell(v) for v in (col['name'], typ, '是' if nullable else '否', default, key, col['comment'])) + ' |')
        out.append('')
    out.extend(['## 初始化与文档再生成', '',
                '新库按 001_init.sql → 002_consumer_coordination.sql → 003_usage_summaries.sql → 004_observer_direct.sql 初始化，直接创建当前结构。', '',
                '存量库按已有结构选择升级脚本。执行前将 SQL 渲染到目标库，具体顺序和核验步骤见[数据库初始化](../deploy/doris/README.md)。', '',
                '- 启用 Observer 直写时，执行 [004_observer_direct.sql](../migrations/doris/upgrades/004_observer_direct.sql)，确认 Observer 来源列已添加且 Kafka 坐标允许 NULL。',
                '- 更新有效用量视图和日/月汇总时，先暂停 usage-worker，等待在途刷新结束并处理未决任务。依次执行 [005_usage_effective.sql](../migrations/doris/upgrades/005_usage_effective.sql) 和 [006_usage_summaries.sql](../migrations/doris/upgrades/006_usage_summaries.sql)。006 重建日/月物化视图并清空刷新覆盖状态，原始事件、通知和刷新审计继续保留。新版 Worker 从在线原始分区重算汇总。',
                '- 升级到名称与 ID 联合分组时，暂停 usage-worker 并等待在途任务结束，执行 [009_usage_summary_names.sql](../migrations/doris/upgrades/009_usage_summary_names.sql)，再执行 010 迁移。', '',
                '- 启用请求正文字段采集时，执行 [007_request_body_column.sql](../migrations/doris/upgrades/007_request_body_column.sql)，确认列变更完成后执行 [008_request_body_event_details.sql](../migrations/doris/upgrades/008_request_body_event_details.sql)。', '',
                '- 新增小时统计时，暂停 Worker 并等待在途任务结束，在 009 基础上执行 [010_usage_hourly.sql](../migrations/doris/upgrades/010_usage_hourly.sql)，再执行 [011_request_hourly.sql](../migrations/doris/upgrades/011_request_hourly.sql) 并更新 Worker 和 CronJob。', '',
                '- 完成 011 后执行 [012_hourly_realtime.sql](../migrations/doris/upgrades/012_hourly_realtime.sql)，仅新增四个普通视图，无需重建物化视图。', '',
                '修改字段或注释后，在隔离空库执行全部初始化脚本，再读取该库元数据生成文档：', '', '```sh',
                'python3 scripts/doris_schema.py document --database metering_schema_test > docs/doris-database-schema.md',
                'make test', '```', '',
                '文档生成只读取元数据，要求目标库与初始化 SQL 的对象清单、列顺序和注释一致，并校验实体表字段的类型与可空性。字段字典保留 SQL COMMENT 原文，对象职责、查询口径和保留策略在生成器中维护。', '',
                '相关说明：[数据库初始化](../deploy/doris/README.md)、[Kafka 事件字段](kafka-event-integration-guide.md)、[小时、日、月汇总口径](spec/daily-monthly-summary-design.md)、[协调与恢复协议](doris-summary-coordination.md)。', ''])
    return '\n'.join(out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['document'])
    parser.add_argument('--database', type=database_name, default='metering_development',
                        help='Validated database containing the current initialized model')
    args = parser.parse_args()
    relations = schema()
    print(document(relations, live_columns(args.database)), end='')


if __name__ == '__main__':
    try:
        main()
    except (ValueError, subprocess.SubprocessError) as error:
        print('Doris schema generation failed: ' + str(error), file=sys.stderr)
        sys.exit(1)
