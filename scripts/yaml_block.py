"""输出块式 YAML；仅依赖标准库，非空集合不使用 flow/JSON 写法。"""
import json
import re


def scalar(item):
    # Kubernetes 按 YAML 1.1 推断类型，保留布尔别名、数字、日期等字符串的引号。
    if (isinstance(item, str) and re.fullmatch(r'[A-Za-z_/][A-Za-z0-9_./@|+-]*(?::[A-Za-z0-9_./@|+-]+)*', item)
            and item.lower() not in {'null', 'true', 'false', 'on', 'off', 'yes', 'no', 'y', 'n'}):
        return item
    return json.dumps(item, ensure_ascii=False, allow_nan=False).replace('\u0085', r'\u0085').replace('\u2028', r'\u2028').replace('\u2029', r'\u2029')


def yaml_block(value, indent=0):
    def field(prefix, item):
        if isinstance(item, (dict, list)) and item:
            return prefix + '\n' + yaml_block(item, indent + 2)
        if (isinstance(item, str) and '\n' in item
                and not re.search(r'[\x00-\x08\x0b-\x1f\x7f-\x9f\u2028\u2029]', item)):
            # 保留首行缩进和末尾换行数，嵌套的 YAML、Lua 也能原样读回。
            marker = '|2' if item.lstrip('\n').startswith((' ', '\t')) else '|'
            if not item.endswith('\n'):
                marker += '-'
            elif item == '\n' or item.endswith('\n\n'):
                marker += '+'
            lines = item.removesuffix('\n').split('\n')
            padding = ' ' * (indent + 2)
            return prefix + ' ' + marker + '\n' + ''.join(
                (padding + line if line else '') + '\n' for line in lines)
        return prefix + ' ' + scalar(item) + '\n'

    space = ' ' * indent
    if isinstance(value, dict):
        return ''.join(field(space + scalar(key) + ':', item) for key, item in value.items())
    if isinstance(value, list):
        return ''.join(field(space + '-', item) for item in value)
    raise ValueError('YAML 根节点必须为映射或列表')
