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
    'observer_batch_receipts': ('Observer', '本地积压恢复及回收', '一个来源卷的冻结批次',
                               '按来源卷分 4 桶，长期保留', '已实现', '确认批次的原始事件或拒绝记录、冲突标记及日期通知已可见。'),
    'events_raw': ('Consumer 或直写 Observer', '冲突核验、明细视图、统计投影', '一条规范事件内容变体',
                   '北京时间请求日期动态分区，保留前 12 个完整月加当月，由 Worker 按月首清理；按观察 ID 分 16 桶',
                   '已实现', '开始事件与结果事件共用 observation_id。Unique Key 使同内容重放幂等，payload_hash 使不同内容保留。'
                   '两种投递模式均将 ingested_at 写为批次冻结时间。Kafka 模式填写 Kafka 坐标，直写模式填写 Observer 来源卷和本地记录 ID。'
                   '启用请求正文字段选择后，request_started 中选中的字段保存为 request_body，并随规范事件保存在 event_json。无有效项的事件及添加该列前的历史行的 request_body 为 NULL。'),
    'request_conflict_ids': ('Consumer 或直写 Observer 批次处理及 Consumer 补偿巡检', 'requests、request_statistics、usage_effective', '一个存在冲突的观察请求',
                             '按观察 ID 分 16 桶；长期保留，当前不自动清理', '已实现',
                             '原始冲突证据过期后仍隔离请求，防止剩余变体重新进入有效统计。'),
    'ingest_rejections': ('Consumer', '运维诊断及消费核验', '一个 Kafka 坐标和原始内容摘要',
                         '按北京时间 Kafka 消息日期动态日分区，按 topic/分区分 8 桶。Worker 按月首清理，保留前 12 个完整月加当月', '已实现',
                         '永久非法消息确认诊断写入后才能越过；未知 schema 会暂停分区，不按普通拒收跳过。原始消息不落库。'),
    'summary_dirty_notifications': ('Consumer、直写 Observer、初始化任务', 'usage-worker', '某日期的一条幂等重算通知',
                                    '按日期/通知 ID 分 4 桶；独立于原始分区保留，当前不自动清理', '已实现',
                                    '新增事件、冲突、初始化或修复触发重算。通知不是用量增量，也不是已消费布尔位；Worker 仅确认成功任务捕获的通知集合。'),
    'consumer_batch_receipts': ('拥有对应分区的 Consumer', 'Consumer 恢复、水位巡检及汇总覆盖核验', '一个冻结 Kafka 批次及其通知集合凭据',
                               '按 topic/分区分 4 桶；当前不自动清理', '已实现',
                               '原始/拒收、冲突、日期通知和本凭据全部确认可见后才提交 Kafka offset。凭据可能领先于提交，MAX(next_offset) 不能证明连续覆盖。'),
    'consumer_partition_origins': ('Consumer 分区初始化或显式接管', 'Consumer 恢复及连续水位巡检', '消费组/分区的一份可信起点事实',
                                  '按 topic/分区分 4 桶；独立保留，当前不自动清理', '已实现',
                                  '新组登记最早可用位置，已有组缺可信起点需显式接管；保留多份不兼容起点并阻塞处理，不做最后写入覆盖。'),
    'consumer_partition_gaps': ('Consumer', 'Consumer 恢复、运维及覆盖核验', '消费组/分区的一条缺口事实',
                               '按 topic/分区分 4 桶；独立保留，当前不自动清理', '已实现',
                               '记录例如 Kafka 保留期导致的缺口。默认暂停，显式恢复位置必须符合恢复约定；恢复后仍保留历史缺口证据。'),
    'event_conflicts': ('逻辑视图，无独立写入', 'event_details、冲突诊断', '同一观察请求和事件 ID 的冲突组',
                        '跨全部在线日期分区查询，无物理存储', '已实现',
                        '按观察请求和事件 ID 分组，只返回内容变体行数大于 1 的事件，并列出摘要。'),
    'event_details': ('逻辑视图，无独立写入', '明细查询、requests', '一个无同事件内容冲突的事件',
                      '无物理存储，继承基础表在线范围', '已实现',
                      '直接从 events_raw 排除同事件内容冲突并投影业务字段，按网关时间事实派生 TTFT/TPOT；请求级冲突还需通过 requests 判断。'),
    'requests': ('逻辑视图，无独立写入', '请求诊断', '一个观察请求，跨在线日期聚合',
                 '无物理存储，查询会涉及全部在线日期证据', '已实现',
                 '合并开始/结果事件并检查内容、开始时间、日期、归属及持久冲突标记。它保留冲突行，通过 has_conflict 标识；冲突行的聚合归属不能作为可信归属使用。'),
    'usage_effective': ('逻辑视图，无独立写入', '用量明细查询、usage_daily_mv', '一条未命中持久冲突标记的结果事件',
                        '无物理存储，继承基础表在线范围', '已实现',
                        '从 events_raw 选取输入与输出 token 均非 NULL 的 usage_observed 事件，保留零值，再按 request_conflict_ids 排除已标记的观察。'
                        '符合条件的响应即使缺少结束标记也会入选。存在冲突的响应在标记写入前可能暂时可见。'),
    'request_statistics': ('逻辑视图，无独立写入', '请求诊断', '日期加观察请求 ID', '继承原始日分区范围', '已实现',
                           '按日期和 observation_id 合并开始与结果事件，保留未知归属。输入和输出 token 及其来源均取结果事件。'
                           'statistics_usage_eligible 和 has_conflict 用于请求诊断。下表 has_conflict 的字段注释沿用旧汇总口径。'
                           '当前日汇总通过 usage_effective 按持久冲突标记排除响应。'),
    'usage_daily_mv': ('usage-worker 显式刷新', '日统计查询、usage_monthly_mv', '北京时间日期加九个统计维度',
                       '按 request_date 日分区，按 customer_id、api_key_id、service_id 分 8 桶，保留前 12 个完整北京时间月加当月',
                       '已实现，生产验收待完成',
                       '仅刷新已结束日期。每条 usage_effective 记录为 usage_record_count 贡献 1，只有开始事件或缺失有效用量时不生成分组。'
                       'model 取 response_model，缺失为 NULL。usage_source 取 input_tokens_source。三个名称按 MAX 带出，未知保持 NULL。'
                       '公共统计含未知客户。客户/API Key 报表过滤未知归属，服务及供应商按已知 ID 查询。'),
    'usage_monthly_mv': ('usage-worker 在日成功后刷新', '月统计查询', '北京时间月首加九个统计维度',
                         '按 request_month 自然月分区，按 customer_id、api_key_id、service_id 分 8 桶，随日视图同步过期',
                         '已实现，生产验收待完成',
                         '按月首和相同九个维度累加日物化视图的指标，当前月累计到昨日。三个名称从日结果按 MAX 带出，全部未知仍为 NULL。'),
    'summary_mv_refresh_runs': ('usage-worker', '任务恢复及通知确认', '统计期加刷新 UUID', '按 period_type 分 4 桶，独立于原始分区保留', '已实现', '提交前持久化恢复信息，成功须匹配 Doris 任务 ID 及完成分区。'),
    'summary_mv_refresh_inputs': ('usage-worker', '通知确认', '日期加刷新 UUID 加通知 ID', '按 stat_date 分 4 桶，独立于原始分区保留', '已实现', '仅确认关联 SUCCEEDED 任务的精确输入。新通知留给下轮。'),
    'summary_mv_refresh_state': ('usage-worker', '查询覆盖和任务状态', '统计期', '按 period_type 分 4 桶，保留最新成功版本、覆盖范围和月依赖的日版本', '已实现', '分别记录覆盖缺口、待生成、过期和刷新成功的空结果。空结果表示该期没有有效用量记录。')
}

VIEW_PURPOSES = {
    'event_conflicts': '同一观察请求及事件 ID 的内容冲突诊断',
    'event_details': '事件业务字段明细投影',
    'requests': '跨在线日期合并开始与结果事件的请求级诊断投影',
    'usage_effective': '输入与输出 token 均已知的响应用量明细',
    'request_statistics': '按北京时间请求日期组织的请求诊断投影',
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
           '本文描述当前唯一采集模型，面向开发、运维和数据使用者。实体表的类型、键、说明来自仓库 DDL；视图类型及可空性按 SQL 和既有类型推导，需在目标 Doris 4.1.3 核验。整数显示宽度和 DECIMALV3 名称归一化为 SQL 类型。', '',
           f'覆盖 {table_count} 张实体表、{table_columns} 个实体字段，以及 {view_count} 个逻辑视图、{view_columns} 个逻辑视图字段，以及 {mv_count} 个异步物化视图。本地 Consumer 与直写 Observer 均可写入 metering_development。新库从初始化脚本创建，存量库可执行对应的独立升级脚本。', '',
           '## 使用口径', '',
           '- 一个观察请求最多包含 request_started、usage_observed 两类事件；查询调用量按 observation_id 统计，不能按事件行数统计。logical_request_id 保存可空、可重复的客户端 ID，x_request_id 保存网关可见的 X-Request-Id。',
           '- 原始用量 NULL 表示未知，0 表示已知零。缓存、推理子项已包含在对应的输入或输出 token 总量中。请求开始事件的输入 token 估算用于诊断，日/月汇总以 usage_effective 的响应记录为准。',
           '- Observer 支持 HTTP/HTTPS 归属查询，环境仅接受 prd/stg/dev；ID 与服务、供应商和客户名称作为请求快照保存。默认缓存成功结果 30 分钟，瞬时故障最多再沿用 15 分钟并保持 mapped；明确错误作废旧值。名称可能来自缓存，历史记录不补写；空 URI 或无可用结果侧为 NULL。',
           '- 采集范围由 Wasm 的 accepted_request_hosts 统一筛选；无效或不匹配的 Host 不产生观察事件，Observer / Consumer 不做服务或 Host 白名单过滤，历史诊断仍按原契约保存。',
           '- 观察取消后保留已完成的单侧归属，未返回侧在原查询截止时间复核旧值回退资格；无法回退时标为 lookup_timeout，快照冻结后不接受迟到回写。',
           '- 业务日期按北京时间；*_at_ms 为标准 Unix 毫秒，数值不作时区偏移，*_elapsed_us 为相对网关请求头的微秒耗时，ttft_ms/tpot_ms 是视图派生毫秒值；DATETIME(3) 是北京时间审计时间。offset 仅在同一 topic/分区比较，first/last 包含，next 不包含。',
           '- Unique Key 是 Doris 幂等键。下述关系是应用逻辑关联，没有声明数据库外键。协调表不是数据库锁，也不使 Kafka/Doris 成为分布式事务。',
           '- usage-worker 已实现 T+1 日/月物化视图刷新、恢复及自然月清理；统计 HTTP API 尚未实现。本地测试不代表生产验收。', '',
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
                '- 启用请求正文字段采集时，执行 [007_request_body_column.sql](../migrations/doris/upgrades/007_request_body_column.sql)，确认列变更完成后执行 [008_request_body_event_details.sql](../migrations/doris/upgrades/008_request_body_event_details.sql)。', '',
                '修改字段或注释后，在隔离空库执行全部初始化脚本，再读取该库元数据生成文档：', '', '```sh',
                'python3 scripts/doris_schema.py document --database metering_schema_test > docs/doris-database-schema.md',
                'make test', '```', '',
                '文档生成只读取元数据，要求目标库与初始化 SQL 的对象清单、列顺序和注释一致，并校验实体表字段的类型与可空性。字段字典保留 SQL COMMENT 原文，对象职责、查询口径和保留策略在生成器中维护。', '',
                '相关说明：[数据库初始化](../deploy/doris/README.md)、[Kafka 事件字段](kafka-event-integration-guide.md)、[日/月汇总口径](spec/daily-monthly-summary-design.md)、[协调与恢复协议](doris-summary-coordination.md)。', ''])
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
