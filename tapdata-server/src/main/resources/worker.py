"""Isolated batch process. One JSON request on stdin, one result on stdout."""
import csv
import io
import json
import os
import re
import sqlite3
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from itertools import islice
from pathlib import Path
from graphlib import TopologicalSorter

MAX_ROWS = 100000
MAX_BYTES = 64 * 1024 * 1024
FILES = {"s3", "local"}
DATABASES = {"postgres", "mysql", "warehouse"}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def allowed(name):
    return set(filter(None, os.getenv(name, "").split(",")))


def directory(config):
    root = Path(config["rootDirectory"]).resolve(strict=True)
    check(root.is_dir() and any(root.is_relative_to(Path(base).resolve())
                                for base in allowed("TAP_FILE_ROOTS")), "目录未授权，请检查 TAP_FILE_ROOTS")
    return root


def local_path(config, key):
    root = directory(config)
    path = (root / key).resolve()
    check(path != root and path.is_relative_to(root) and not Path(key).is_absolute(), "文件路径越界")
    return path


def client(config, timeout=6):
    kind = config["kind"]
    if kind == "local":
        return directory(config)
    if kind == "s3":
        check(config["bucket"] in allowed("TAP_BUCKETS"), "Bucket 未授权")
        import boto3
        return boto3.client("s3", region_name=config["region"])
    address = f"{config['host']}:{config['port']}"
    check(address in allowed("TAP_ENDPOINTS"), "地址未授权，请检查 TAP_ENDPOINTS")
    ref = config.get("credentialRef")
    check(not ref or (ref in allowed("TAP_CREDENTIALS") and ref in os.environ), "凭据引用未配置")
    password = os.getenv(ref) if ref else ""
    if kind == "kafka":
        from kafka import KafkaConsumer
        return KafkaConsumer(**kafka_options(config, password), enable_auto_commit=False,
                             auto_offset_reset="earliest", consumer_timeout_ms=3000)
    args = dict(host=config["host"], port=config["port"], database=config["database"],
                password=password, connect_timeout=timeout)
    if kind == "postgres":
        import psycopg2
        return psycopg2.connect(user=config["username"], options=f"-c statement_timeout={timeout * 1000}", **args)
    if kind == "mysql":
        import pymysql
        return pymysql.connect(user=config["username"], read_timeout=timeout, write_timeout=timeout, **args)
    import clickhouse_connect
    return clickhouse_connect.get_client(username=config["username"], **args)


def kafka_options(config, password):
    props = dict(bootstrap_servers=f"{config['host']}:{config['port']}")
    if config.get("username"):
        props.update(security_protocol="SASL_SSL", sasl_mechanism="PLAIN",
                     sasl_plain_username=config["username"], sasl_plain_password=password)
    return props


def identifier(value, kind):
    quote = '"' if kind == "postgres" else chr(96)
    check(value and all(re.fullmatch(r"[\w$ -]+", part) for part in value.split(".")), "表名或列名无效")
    return ".".join(quote + part + quote for part in value.split("."))


def query(config, sql, limit, timeout=30):
    with closing(client(config, timeout)) as db:
        if config["kind"] == "warehouse":
            result = db.query(sql, settings={"readonly": 1, "max_result_rows": limit,
                                              "result_overflow_mode": "break"})
            return list(islice(result.named_results(), limit))
        with db.cursor() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")
            cursor.execute(sql)
            fields = [col[0] for col in cursor.description]
            return [dict(zip(fields, row)) for row in cursor.fetchmany(limit)]


def metadata(config):
    kind = config["kind"]
    if kind in DATABASES:
        if kind == "warehouse":
            sql = "SELECT database AS ns, table AS tbl, name AS field, type AS dtype, is_in_primary_key AS pk FROM system.columns WHERE database=currentDatabase() ORDER BY table, position"
        else:
            scope = "c.table_schema=DATABASE()" if kind == "mysql" else "c.table_schema NOT IN ('information_schema','pg_catalog')"
            sql = f"""SELECT c.table_schema AS ns,c.table_name AS tbl,c.column_name AS field,c.data_type AS dtype,
                EXISTS (SELECT 1 FROM information_schema.table_constraints t JOIN information_schema.key_column_usage k
                ON t.constraint_name=k.constraint_name AND t.table_schema=k.table_schema AND t.table_name=k.table_name
                WHERE t.constraint_type='PRIMARY KEY' AND t.table_name=c.table_name AND t.table_schema=c.table_schema
                AND k.column_name=c.column_name) AS pk FROM information_schema.columns c
                WHERE {scope} ORDER BY c.table_schema,c.table_name,c.ordinal_position LIMIT 20000"""
        tables = {}
        for row in query(config, sql, 20000):
            tables.setdefault(row["ns"] + "." + row["tbl"], []).append(row)
        return tables
    resource = client(config)
    if kind == "local":
        keys = (str(p.relative_to(resource)) for p in resource.rglob("*") if p.is_file() and not p.is_symlink())
        return dict.fromkeys(islice(keys, 1000), [])
    with closing(resource):
        if kind == "kafka":
            return dict.fromkeys(sorted(resource.topics()), [])
        objects = resource.list_objects_v2(Bucket=config["bucket"]).get("Contents", [])
        return {item["Key"]: [] for item in objects}


def read_file(config, node, limit):
    key = node["filePath"]
    if config["kind"] == "local":
        path = local_path(config, key)
        check(path.is_file() and path.stat().st_size <= MAX_BYTES, "文件不存在或超过 64 MiB")
        raw = path.read_bytes()
    else:
        response = client(config).get_object(Bucket=config["bucket"], Key=key)
        check(response["ContentLength"] <= MAX_BYTES, "文件超过 64 MiB")
        raw = response["Body"].read()
    if node["fileFormat"] == "Parquet":
        import pyarrow.parquet as pq
        batches = pq.ParquetFile(io.BytesIO(raw)).iter_batches(batch_size=min(limit, 2048))
        return list(islice((row for batch in batches for row in batch.to_pylist()), limit))
    stream = io.StringIO(raw.decode(node.get("encoding", "utf-8-sig")))
    if node["fileFormat"] == "JSONL":
        rows = (json.loads(line) for line in stream if line.strip())
    else:
        reader = csv.DictReader(stream, delimiter=node.get("delimiter", ","))
        if node.get("header") is False:
            first = next(csv.reader(stream, delimiter=node.get("delimiter", ",")), [])
            stream.seek(0)
            reader.fieldnames = [f"col{i+1}" for i in range(len(first))]
        rows = reader
    return list(islice(rows, limit))


def select_sql(node):
    kind = node["kind"]
    if not node.get("query"):
        return "SELECT * FROM " + identifier(node["table"], kind)
    import sqlglot
    from sqlglot import exp
    dialect = "clickhouse" if kind == "warehouse" else kind
    statements = sqlglot.parse(node["query"], read=dialect)
    check(len(statements) == 1 and isinstance(statements[0], exp.Select)
          and not statements[0].find(exp.Into, exp.DML, exp.DDL, exp.Lock), "仅允许单条只读 SELECT")
    return statements[0].sql(dialect=dialect, comments=False)


def read(config, node, limit, cursor=None):
    if node["kind"] in FILES:
        return read_file(config, node, limit)
    if node["kind"] == "kafka":
        with closing(client(config)) as consumer:
            check(node["table"] in consumer.topics(), "Topic 不存在")
            consumer.subscribe([node["table"]])
            return [json.loads(msg.value) for msg in islice(consumer, limit)]
    sql = f"SELECT * FROM ({select_sql(node)}) AS sample_data"
    if node.get("increment"):
        column = identifier(node["increment"], node["kind"])
        if cursor is not None:
            sql += f" WHERE {column} > {int(cursor)}"
        sql += f" ORDER BY {column}"
        limit = min(limit, node.get("batch", 1000) + 1)
    return query(config, f"{sql} LIMIT {limit}", limit, node.get("timeout",30))


def write_file(config, node, rows):
    target = node["filePath"]
    if node["fileFormat"] == "Parquet":
        import pyarrow as pa
        import pyarrow.parquet as pq
        stream = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows), stream)
        raw = stream.getvalue()
    else:
        stream = io.StringIO()
        if node["fileFormat"] == "JSONL":
            for row in rows:
                stream.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
        else:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]), delimiter=node.get("delimiter", ","))
            if node.get("header", True):
                writer.writeheader()
            writer.writerows(rows)
        raw = stream.getvalue().encode(node.get("encoding", "utf-8"))
    if config["kind"] == "s3":
        client(config).put_object(Bucket=config["bucket"], Key=target, Body=raw)
        return
    path = local_path(config, target)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        try:
            tmp.write(raw)
            tmp.close()
            os.replace(tmp.name, path)
        finally:
            Path(tmp.name).unlink(missing_ok=True)


def write(config, node, rows):
    if not rows:
        if node["kind"] in FILES:
            raise ValueError("无输出记录，已保留原文件")
        return
    kind = node["kind"]
    if kind in FILES:
        write_file(config, node, rows)
        return
    if kind == "kafka":
        from kafka import KafkaProducer
        client(config).close()
        with closing(KafkaProducer(**kafka_options(config, os.getenv(config.get("credentialRef") or "", "")))) as producer:
            for row in rows:
                producer.send(node["table"], json.dumps(row, default=str).encode()).get(timeout=15)
        return
    fields = list(rows[0])
    columns = ", ".join(identifier(field, kind) for field in fields)
    table = identifier(node["table"], kind)
    sql = f"INSERT INTO {table} ({columns}) VALUES ({','.join(['%s'] * len(fields))})"
    size = node.get("batch", 1000)
    with closing(client(config, node.get("timeout",30))) as db:
        for offset in range(0, len(rows), size):
            values = [[row[field] for field in fields] for row in rows[offset:offset+size]]
            if kind == "warehouse":
                db.insert(node["table"], values, column_names=fields)
            else:
                with db.cursor() as cursor:
                    cursor.executemany(sql, values)
        if kind != "warehouse":
            db.commit()

def evaluate(db, expression, row):
    columns = ",".join('?' + ' AS "' + key.replace('"', '""') + '"' for key in row)
    query_text = f"SELECT ({expression}) FROM (SELECT {columns or '1'})"
    values = [v if isinstance(v, (str, int, float, bytes, type(None))) else str(v) for v in row.values()]
    return db.execute(query_text, values).fetchone()[0]


def transform(node, rows):
    rules = node.get("rules", [])
    if node.get("table"):
        check(node["kind"] == "filter", "请将原有映射转换为字段规则")
        rules = [dict(operation="keep", expression=node["table"])] + rules
    check(rules, "请添加处理规则")
    output = []
    seen = [set() for _ in rules]
    with closing(sqlite3.connect(":memory:")) as db:
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 1000000)
        db.setlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH, 64000)
        if hasattr(db, "setconfig"):
            db.setconfig(sqlite3.SQLITE_DBCONFIG_DQS_DML, False)

        def authorize(action, name, function, *_):
            if action == sqlite3.SQLITE_SELECT or (action == sqlite3.SQLITE_FUNCTION and
                    function in {"upper","lower","replace","substr","trim","round","abs","coalesce",
                                 "ifnull","nullif","length","date","datetime","strftime","printf","concat","like"}):
                return sqlite3.SQLITE_OK
            return sqlite3.SQLITE_DENY

        db.set_authorizer(authorize)
        if not rows:
            for rule in rules:
                try:
                    evaluate(db, rule["expression"], {})
                except sqlite3.OperationalError as exc:
                    if "no such column" not in str(exc):
                        raise
        for original in rows:
            result = {} if node["kind"] == "transform" else dict(original)
            for index, rule in enumerate(rules):
                op = rule["operation"]
                value = evaluate(db, rule["expression"], original if op == "map" else result)
                if op == "keep" and not value:
                    break
                if op == "deduplicate":
                    if value in seen[index]:
                        break
                    seen[index].add(value)
                if op in {"assign", "map"}:
                    result[rule["field"]] = value
            else:
                output.append(result)
    return output


def read_batch(config, node, limit, cursor):
    for attempt in range(node.get("retries", 0) + 1):
        try:
            return read(config, node, limit, cursor), attempt
        except (ValueError, ImportError, FileNotFoundError):
            raise
        except Exception:
            if attempt >= node.get("retries", 0):
                raise
            time.sleep(2 ** attempt)


def process(request, report):
    action = request["action"]
    if action == "format":
        import sqlglot
        node = request["graph"]
        dialect = "clickhouse" if node["kind"] == "warehouse" else node["kind"]
        return {"sql": sqlglot.parse_one(select_sql(node), read=dialect).sql(dialect=dialect, pretty=True)}
    if action == "metadata":
        return {"tables": metadata(request["connection"])}
    if action == "test":
        config = request["connection"]
        if config["kind"] in DATABASES:
            query(config, "SELECT 1", 1)
        else:
            metadata(config)
        return {"message": "连接正常"}

    graph = request["graph"]
    configs = {c["id"]: c for c in request["connections"]}
    nodes = {n["id"]: n["data"] for n in graph["nodes"] if n["data"].get("enabled", True)}
    parents = {key: set() for key in nodes}
    children = {key: set() for key in nodes}
    for edge in graph["edges"]:
        a, b = edge["source"], edge["target"]
        if a in nodes and b in nodes:
            parents[b].add(a)
            children[a].add(b)
    order = list(TopologicalSorter(parents).static_order())
    focus = request.get("focus")
    if focus:
        check(action == "preview" and focus in nodes, "请选择已启用的节点")
        required = {focus}
        for key in reversed(order):
            if key in required:
                required.update(parents[key])
        order = [key for key in order if key in required]
    check(order, "没有可执行节点")
    outputs = {}
    destinations = []
    metrics = report["metrics"]
    cursors = request.get("cursors") or {}
    incremental = any(n.get("increment") and n["category"] == "数据源" for n in nodes.values())
    for key in order:
        node = nodes[key]
        report.update(node=key, label=node["label"])
        start = time.monotonic()
        attempts = 0
        check(1 <= node.get("timeout", 30) <= 300 and 0 <= node.get("retries", 0) <= 3
              and 1 <= node.get("concurrency", 1) <= 4, "请检查超时、并发和重试参数")
        role, kind = node["category"], node["kind"]
        check(node["label"].strip() and 1 <= node.get("batch", 1000) <= MAX_ROWS, "名称或批次大小无效")
        check((role == "数据源") == (not parents[key]), "请检查上游连接")
        if not focus:
            check((role == "数据目标") == (not children[key]), "请检查下游连接")
        config = configs.get(node.get("connectionId"))
        if kind in ("filter", "transform"):
            check(role == "数据处理", "处理组件角色错误")
        else:
            check(config and config["kind"] == kind and role in ("数据源","数据目标"), "请检查数据连接")
            check(node.get("filePath") if kind in FILES else node.get("table") or
                  (role == "数据源" and kind in DATABASES and node.get("query")), "请填写读写范围")
        inputs = [row for parent in sorted(parents[key]) for row in outputs[parent]]
        limit = MAX_ROWS if action == "run" else 50
        if role == "数据源":
            check("increment" not in node or node["increment"].strip(), "请填写增量字段")
            rows, attempts = read_batch(config, node, limit + 1, cursors.get(key))
            if node.get("increment"):
                check(kind in DATABASES, "增量模式仅适用于数据库")
                values = [row.get(node["increment"]) for row in rows]
                check(all(type(v) is int for v in values) and len(values) == len(set(values)),
                      "增量字段需为唯一且非空的递增整数")
                rows = rows[:node.get("batch", 1000)]
                if rows:
                    cursors[key] = rows[-1][node["increment"]]
            if action != "run":
                rows = rows[:limit]
            check(all(isinstance(r, dict) for r in rows), "需要 JSON 对象记录")
        elif role == "数据处理":
            concurrency = node.get("concurrency", 1)
            if concurrency > 1 and inputs:
                check(not any(r["operation"] == "deduplicate" for r in node.get("rules", [])),
                      "去重规则需使用单线程")
                size = (len(inputs) + concurrency - 1) // concurrency
                chunks = [inputs[i:i+size] for i in range(0, len(inputs), size)]
                with ThreadPoolExecutor(max_workers=concurrency) as pool:
                    rows = [row for part in pool.map(lambda part: transform(node, part), chunks) for row in part]
            else:
                rows = transform(node, inputs)
        else:
            rows = inputs
            check(not incremental or kind not in FILES, "增量同步请选择追加写入的目标")
            destinations.append(key)
            if kind in FILES:
                check(all(not (other.get("connectionId") == node["connectionId"]
                          and other.get("filePath") == node["filePath"]) for other in nodes.values()
                          if other is not node), "目标路径与其他节点相同，请更换输出文件")
            if action == "validate" or action == "run":
                if kind in DATABASES:
                    fields = metadata(config)
                    table = node["table"]
                    if "." not in table:
                        table = ("public" if kind == "postgres" else config["database"]) + "." + table
                    check(table in fields, "目标表不存在")
                    if rows:
                        missing = set(rows[0]) - {f["field"] for f in fields[table]}
                        check(not missing, "目标缺少字段 " + ", ".join(missing))
                        for field in fields[table]:
                            dtype = field["dtype"].lower()
                            for row in rows[:50]:
                                value = row.get(field["field"])
                                if value is None:
                                    continue
                                try:
                                    if re.fullmatch(r"(smallint|bigint|integer|u?int[0-9]*)", dtype):
                                        int(str(value))
                                    if dtype.startswith(("float", "real", "decimal", "numeric", "double")):
                                        float(value)
                                except (ValueError, TypeError):
                                    raise ValueError(f"字段 {field['field']} 无法转换为 {dtype}") from None
                elif kind == "local":
                    local_path(config, node["filePath"])
                else:
                    options = metadata(config)
                    if kind == "kafka":
                        check(node["table"] in options, "目标 Topic 不存在")
        check(len(rows) <= MAX_ROWS, "单批超过 10 万行，请缩小读取范围")
        outputs[key] = rows
        metrics[key] = dict(label=node["label"], role=role, retries=attempts, inputs=len(inputs), outputs=len(rows),
                            ms=round((time.monotonic()-start)*1000, 2))
        if action == "preview" and (key == focus or not children[key]):
            report.update(before=inputs[:50], after=rows[:50])
    if action == "run":
        for key in destinations:
            node = nodes[key]
            report.update(node=key, label=node["label"])
            start = time.monotonic()
            write(configs[node["connectionId"]], node, outputs[key])
            metrics[key].update(written=len(outputs[key]), ms=round((time.monotonic()-start)*1000, 2))
    if cursors:
        report["cursors"] = cursors
    report.pop("node", None)
    report.pop("label", None)
    return {"message": "执行完成" if action == "run" else "检查通过"}


if __name__ == "__main__":
    report = {"metrics": {}}
    try:
        request = json.load(sys.stdin)
        report.update(process(request, report))
        payload = json.dumps(report, ensure_ascii=False, default=str, allow_nan=False)
        check(len(payload.encode()) < 8000000, "预览数据过大")
        print(payload)
    except Exception as exc:
        reason = str(exc)[:250] if isinstance(exc, (ValueError, sqlite3.Error)) else type(exc).__name__
        if isinstance(exc, ImportError):
            reason = f"缺少执行依赖 {exc.name}"
        print(json.dumps({k: report[k] for k in ("node", "label", "metrics") if k in report} | {"error": reason}))
