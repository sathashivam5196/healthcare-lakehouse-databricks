"""Bronze/Silver/Gold/entrypoint logic tested against a fake Spark.

No PySpark/Java is needed locally: the fake ``pyspark.sql.functions`` built
here record expression trees and evaluate them over dict rows. Crucially it
mimics the serverless failure that motivated the fix -- ``to_json`` applied
to a STRING raises -- and ``select``/``filter`` on a missing column raises,
standing in for Spark's ``AnalysisException``.
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

from src.ingestion.schemas import AdverseEventRaw, EnforcementRaw, HospitalRaw
from src.transformations import databricks_main
from src.transformations.bronze import (
    BRONZE_COLUMNS,
    add_audit_columns,
    bronze_ddl,
    ensure_raw_payload,
    ingest_batch,
    payload_hash_expr,
)
from src.transformations.gold import build_gold, gold_ddl
from src.transformations.silver import (
    ADVERSE_EVENT_SCHEMA_DDL,
    DRUG_RECALL_SCHEMA_DDL,
    HOSPITAL_SCHEMA_DDL,
    _ansi_safe_date,
    _try_cast,
    _try_cast_double,
    _try_cast_int,
    flatten_adverse,
    flatten_hospitals,
    flatten_recalls,
    scd2_merge_sql,
    silver_ddl,
)
from tests.conftest import adverse_payload, hospital_payload, recall_payload

_FIXED_TS = datetime(2026, 12, 11, 2, 0, 0)
CATALOG = "healthcare_dev"
BATCH = "b-test"


# --------------------------------------------------------------------------- #
# Fake Spark types / columns / DataFrame
# --------------------------------------------------------------------------- #
class _FakeDataType:
    pass


class StringType(_FakeDataType):
    pass


class TimestampType(_FakeDataType):
    pass


class DateType(_FakeDataType):
    pass


class BooleanType(_FakeDataType):
    pass


class LongType(_FakeDataType):
    pass


class IntegerType(_FakeDataType):
    pass


class DoubleType(_FakeDataType):
    pass


class NullType(_FakeDataType):
    pass


class ArrayType(_FakeDataType):
    pass


class StructType(_FakeDataType):
    def __init__(self, fields=()):
        self.fields = list(fields)


class _StructField:
    def __init__(self, name, data_type):
        self.name = name
        self.dataType = data_type


def _dtype_to_type(dtype) -> _FakeDataType:
    if isinstance(dtype, _FakeDataType):
        return dtype
    if isinstance(dtype, type):
        return dtype()
    text = str(dtype).lower()
    if "array" in text:
        return ArrayType()
    if "timestamp" in text:
        return TimestampType()
    if text == "date":
        return DateType()
    if "bool" in text:
        return BooleanType()
    if "double" in text or "float" in text:
        return DoubleType()
    if "bigint" in text or "long" in text:
        return LongType()
    if "int" in text:
        return IntegerType()
    if "struct" in text:
        return StructType()
    return StringType()


def _field(name, dtype=StringType) -> _StructField:
    return _StructField(name, _dtype_to_type(dtype))


class _FakeColumn:
    __hash__ = object.__hash__

    def __init__(self, op, args=(), alias=None):
        self._op = op
        self._args = tuple(args)
        self._alias = alias

    def alias(self, name):
        return _FakeColumn(self._op, self._args, name)

    def cast(self, dtype):
        return _FakeColumn("cast", (self, dtype))

    def desc(self):
        return _FakeColumn("desc", (self,))

    def asc(self):
        return _FakeColumn("asc", (self,))

    def over(self, window):
        return _FakeColumn("row_number_over", (self, window))

    def isin(self, *values):
        return _FakeColumn("isin", (self, *values))

    def isNotNull(self):
        return _FakeColumn("isnotnull", (self,))

    def isNull(self):
        return _FakeColumn("isnull", (self,))

    def otherwise(self, value):
        return _FakeColumn("when_otherwise", (self, value))

    def __getitem__(self, key):
        return _FakeColumn("getitem", (self, key))

    def __eq__(self, other):
        return _FakeColumn("eq", (self, other))

    def __ne__(self, other):
        return _FakeColumn("ne", (self, other))

    def __gt__(self, other):
        return _FakeColumn("gt", (self, other))

    def __ge__(self, other):
        return _FakeColumn("ge", (self, other))

    def __lt__(self, other):
        return _FakeColumn("lt", (self, other))

    def __le__(self, other):
        return _FakeColumn("le", (self, other))

    def __and__(self, other):
        return _FakeColumn("and", (self, other))

    def __or__(self, other):
        return _FakeColumn("or", (self, other))


class _BoundColumn(_FakeColumn):
    """A column already bound to a concrete value (``transform`` lambda arg)."""

    def __init__(self, value):
        super().__init__("bound", (value,))


class _FakeWindowSpec:
    """``Window.partitionBy(...).orderBy(...)`` spec (columns or names)."""

    def __init__(self, partition_cols=(), order_cols=()):
        self.partition_cols = tuple(partition_cols)
        self.order_cols = tuple(order_cols)

    def orderBy(self, *cols):  # noqa: N802 - mirrors Spark Window API
        return _FakeWindowSpec(self.partition_cols, cols)

    def partitionBy(self, *cols):  # noqa: N802
        return _FakeWindowSpec(cols, self.order_cols)


class _FakeWindow:
    """Minimal stand-in for ``pyspark.sql.Window`` used by dedup tests."""

    @staticmethod
    def partitionBy(*cols):  # noqa: N802 - mirrors Spark Window API
        return _FakeWindowSpec(cols)

    @staticmethod
    def orderBy(*cols):  # noqa: N802
        return _FakeWindowSpec((), cols)


def _make_functions() -> SimpleNamespace:
    def node(op, *args):
        return _FakeColumn(op, args)

    return SimpleNamespace(
        col=lambda name: node("col", name),
        lit=lambda value: node("lit", value),
        struct=lambda *cols: node("struct", *cols),
        to_json=lambda col: node("to_json", col),
        sha2=lambda col, bits: node("sha2", col, bits),
        from_json=lambda col, schema: node("from_json", col, schema),
        element_at=lambda col, idx: node("element_at", col, idx),
        transform=lambda col, fn: node("transform", col, fn),
        to_date=lambda col, fmt: node("to_date", col, fmt),
        expr=lambda sql: node("expr", sql),
        when=lambda cond, val: node("when", cond, val),
        trim=lambda col: node("trim", col),
        upper=lambda col: node("upper", col),
        lower=lambda col: node("lower", col),
        length=lambda col: node("length", col),
        size=lambda col: node("size", col),
        coalesce=lambda *cols: node("coalesce", *cols),
        concat_ws=lambda sep, *cols: node("concat_ws", sep, *cols),
        row_number=lambda: node("row_number"),
        current_timestamp=lambda: node("current_timestamp"),
    )


def _lookup(row, name):
    if name in row:
        return row[name]
    current = row
    for part in str(name).split("."):
        part = part.strip("`")
        if isinstance(current, dict):
            current = current.get(part)
        elif isinstance(current, list) and part.isdigit():
            idx = int(part)
            current = current[idx] if idx < len(current) else None
        else:
            return None
        if current is None:
            return None
    return current


_TRY_TO_DATE_RE = re.compile(
    r"try_to_date\s*\(\s*(.+?)\s*,\s*'([^']*)'\s*\)\s*$", re.I | re.S)
_TRY_CAST_RE = re.compile(
    r"try_cast\s*\(\s*(.+?)\s+AS\s+([A-Za-z]+(?:\s*\(\d+(?:\s*,\s*\d+)?\))?)\s*\)\s*$",
    re.I | re.S)
_TRY_DIVIDE_RE = re.compile(r"try_divide\s*\((.*)\)\s*$", re.I | re.S)


def _strict_parse_date(text, fmt):
    """Parse ``text`` strictly in ``fmt`` (round-trip checked), else raise."""
    if fmt == "yyyy-MM-dd":
        parsed = datetime.strptime(text, "%Y-%m-%d")
        if parsed.strftime("%Y-%m-%d") != text:
            raise ValueError(text)
        return parsed.date()
    if fmt == "yyyyMMdd":
        if len(text) != 8 or not text.isdigit():
            raise ValueError(text)
        parsed = datetime.strptime(text, "%Y%m%d")
        if parsed.strftime("%Y%m%d") != text:
            raise ValueError(text)
        return parsed.date()
    raise ValueError(f"unsupported fake date format {fmt!r}")


def _try_parse_date(value, fmt):
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return _strict_parse_date(str(value).strip(), fmt)
    except (TypeError, ValueError):
        return None  # try_to_date semantics: NULL instead of raising


def _try_parse_value(value, dtype_sql):
    """``try_cast`` semantics: invalid input -> None, never raises."""
    if value is None:
        return None
    dtype = str(dtype_sql).strip().upper().split("(")[0].strip()
    if dtype in ("INT", "INTEGER", "BIGINT", "LONG", "SMALLINT", "SHORT"):
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, int):
            return value
        if isinstance(value, float):
            return int(value) if value.is_integer() else None
        text = str(value).strip()
        return int(text) if re.fullmatch(r"[+-]?\d+", text) else None
    if dtype in ("DOUBLE", "FLOAT", "DECIMAL", "NUMERIC"):
        try:
            return float(str(value).strip()) if isinstance(value, str) \
                else float(value)
        except (TypeError, ValueError):
            return None
    if dtype in ("BOOLEAN", "BOOL"):
        if isinstance(value, bool):
            return value
        text = str(value).strip().lower()
        if text in ("true", "1"):
            return True
        if text in ("false", "0"):
            return False
        return None
    if dtype == "DATE":
        return _try_parse_date(value, "yyyy-MM-dd") or _try_parse_date(value, "yyyyMMdd")
    if dtype in ("STRING", "TEXT", "VARCHAR"):
        return value if isinstance(value, str) else str(value)
    return None


def _split_top_level_commas(text):
    parts, depth, current, in_quote = [], 0, [], False
    for ch in text:
        if ch == "'":
            in_quote = not in_quote
        elif not in_quote and ch == "(":
            depth += 1
        elif not in_quote and ch == ")":
            depth -= 1
        if ch == "," and not in_quote and depth == 0:
            parts.append("".join(current))
            current = []
        else:
            current.append(ch)
    if current:
        parts.append("".join(current))
    return [p.strip() for p in parts]


def _resolve_expr_ref(token, row):
    token = str(token).strip()
    if len(token) >= 2 and token[0] == "'" and token[-1] == "'":
        return token[1:-1].replace("''", "'")
    if re.fullmatch(r"[+-]?\d+", token):
        return int(token)
    if re.fullmatch(r"[+-]?(?:\d+\.\d*|\.\d+)", token):
        return float(token)
    return _lookup(row, token)


def _eval_expr(sql, row):
    """Evaluate the ``F.expr`` SQL shapes the ANSI-safe helpers emit."""
    text = str(sql).strip().rstrip(";")
    match = _TRY_TO_DATE_RE.match(text)
    if match:
        return _try_parse_date(_resolve_expr_ref(match.group(1), row), match.group(2))
    match = _TRY_CAST_RE.match(text)
    if match:
        return _try_parse_value(_resolve_expr_ref(match.group(1), row), match.group(2))
    match = _TRY_DIVIDE_RE.match(text)
    if match:
        parts = _split_top_level_commas(match.group(1))
        if len(parts) != 2:
            raise AssertionError(f"fake Spark cannot evaluate expr {sql!r}")
        numerator = _resolve_expr_ref(parts[0], row)
        denominator = _resolve_expr_ref(parts[1], row)
        if numerator is None or denominator is None or denominator == 0:
            return None  # try_divide: NULL instead of DIVIDE_BY_ZERO
        return numerator / denominator
    raise AssertionError(f"fake Spark cannot evaluate expr {sql!r}")


def _cast_value(value, dtype):
    if value is None:
        return None
    text = str(dtype).lower()
    if "array" in text:
        return list(value) if isinstance(value, list) else value
    if "timestamp" in text or text == "date":
        return value
    if "bool" in text:
        return value if isinstance(value, bool) else str(value).lower() == "true"
    if "double" in text or "float" in text:
        # Strict cast (ANSI): invalid numeric input raises, unlike try_cast.
        try:
            return float(str(value).strip()) if isinstance(value, str) \
                else float(value)
        except (TypeError, ValueError) as exc:
            raise AssertionError(
                f"[CAST_INVALID_INPUT] {value!r} cannot be cast to {dtype} "
                "under ANSI mode in fake Spark") from exc
    if "int" in text or "long" in text:
        # Strict cast (ANSI): invalid numeric input raises, unlike try_cast.
        parsed = _try_parse_value(value, "INT")
        if parsed is None:
            raise AssertionError(
                f"[CAST_INVALID_INPUT] {value!r} cannot be cast to {dtype} "
                "under ANSI mode in fake Spark")
        return parsed
    return value if isinstance(value, str) else str(value)


def _eval(node, row):
    if isinstance(node, _BoundColumn):
        return node._args[0]
    if not isinstance(node, _FakeColumn):
        return node
    op, args = node._op, node._args
    if op == "col":
        return _lookup(row, args[0])
    if op == "lit":
        return args[0]
    if op == "struct":
        out = {}
        for arg in args:
            if arg == "*":
                out.update(row)
            else:
                out[_expr_name(arg)] = _eval(arg, row)
        return out
    if op == "to_json":
        value = _eval(args[0], row)
        if isinstance(value, str):
            raise AssertionError(
                'to_json on STRING would raise AnalysisException '
                "[DATATYPE_MISMATCH.INVALID_JSON_SCHEMA] on Databricks")
        return None if value is None else json.dumps(value, default=str)
    if op == "sha2":
        value = _eval(args[0], row)
        return None if value is None else hashlib.sha256(str(value).encode()).hexdigest()
    if op == "trim":
        value = _eval(args[0], row)
        return None if value is None else str(value).strip()
    if op in ("upper", "lower"):
        value = _eval(args[0], row)
        if value is None:
            return None
        return str(value).upper() if op == "upper" else str(value).lower()
    if op in ("length", "size"):
        value = _eval(args[0], row)
        return None if value is None else len(value)
    if op == "current_timestamp":
        return _FIXED_TS
    if op == "from_json":
        value = _eval(args[0], row)
        if not isinstance(value, str) or not value.strip():
            return None
        try:
            return json.loads(value)
        except ValueError:
            return None  # permissive: malformed JSON -> null struct
    if op == "getitem":
        base, key = _eval(args[0], row), args[1]
        if isinstance(base, dict):
            return base.get(key)
        if isinstance(base, list) and isinstance(key, int):
            return base[key] if -len(base) <= key < len(base) else None
        return None
    if op == "element_at":
        base, idx = _eval(args[0], row), args[1]
        if not isinstance(base, list) or idx == 0:
            return None
        pos = idx - 1 if idx > 0 else len(base) + idx
        return base[pos] if 0 <= pos < len(base) else None
    if op == "transform":
        base, fn = _eval(args[0], row), args[1]
        if not isinstance(base, list):
            return None
        return [_eval(fn(_BoundColumn(item)), {}) for item in base]
    if op == "expr":
        return _eval_expr(args[0], row)
    if op == "to_date":
        # Strict (ANSI) semantics: only the requested format parses;
        # anything else raises, mimicking CANNOT_PARSE_TIMESTAMP on
        # Databricks Serverless. Production code must use try_to_date.
        value = _eval(args[0], row)
        if value is None or (isinstance(value, str) and not value.strip()):
            return None
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        text = str(value).strip()
        fmt = args[1] if len(args) > 1 else "yyyy-MM-dd"
        try:
            return _strict_parse_date(text, fmt)
        except (TypeError, ValueError) as exc:
            raise AssertionError(
                f"[CANNOT_PARSE_TIMESTAMP] Text '{text}' could not be parsed "
                f"at index 4 with format '{fmt}' under ANSI mode in fake Spark; "
                "use try_to_date to tolerate invalid input") from exc
    if op == "cast":
        return _cast_value(_eval(args[0], row), args[1])
    if op == "isin":
        return _eval(args[0], row) in args[1:]
    if op in ("eq", "ne", "gt", "ge", "lt", "le"):
        left, right = _eval(args[0], row), _eval(args[1], row)
        if left is None or right is None:
            return None
        return {"eq": left == right, "ne": left != right, "gt": left > right,
                "ge": left >= right, "lt": left < right, "le": left <= right}[op]
    if op == "and":
        return bool(_eval(args[0], row)) and bool(_eval(args[1], row))
    if op == "or":
        return bool(_eval(args[0], row)) or bool(_eval(args[1], row))
    if op == "isnotnull":
        return _eval(args[0], row) is not None
    if op == "isnull":
        return _eval(args[0], row) is None
    if op == "when":
        return _eval(args[1], row) if _eval(args[0], row) else None
    if op == "when_otherwise":
        when_node, other = args
        return _eval(when_node._args[1], row) if _eval(when_node._args[0], row) \
            else _eval(other, row)
    if op == "coalesce":
        for arg in args:
            value = _eval(arg, row)
            if value is not None:
                return value
        return None
    if op == "concat_ws":
        sep, cols = args[0], args[1:]
        values = [_eval(arg, row) for arg in cols]
        return sep.join(str(v) for v in values if v is not None and v != "")
    if op in ("desc", "asc"):
        return _eval(args[0], row)
    if op == "row_number_over":
        # Per-row fallback; ``withColumn`` computes real partition ranks.
        return 1
    if op == "row_number":
        return 1
    raise AssertionError(f"fake Spark cannot evaluate op {op!r}")


def _expr_name(node):
    if not isinstance(node, _FakeColumn):
        return str(node)
    if node._alias:
        return node._alias
    if node._op == "col":
        return str(node._args[0]).strip("`")
    if node._op in ("cast", "upper", "lower", "trim", "length", "element_at"):
        return _expr_name(node._args[0])
    if node._op == "getitem":
        return str(node._args[1])
    if node._op == "coalesce" and node._args:
        return _expr_name(node._args[0])
    return node._op


def _infer_type(node, field_map):
    if not isinstance(node, _FakeColumn):
        return StringType()
    op = node._op
    if op == "col":
        return field_map.get(str(node._args[0]).strip("`"), StringType())
    if op == "lit":
        value = node._args[0]
        if isinstance(value, bool):
            return BooleanType()
        if isinstance(value, int):
            return LongType()
        if isinstance(value, float):
            return DoubleType()
        return NullType() if value is None else StringType()
    if op in ("to_json", "sha2", "trim", "upper", "lower", "element_at", "getitem"):
        return StringType()
    if op == "current_timestamp":
        return TimestampType()
    if op == "to_date":
        return DateType()
    if op in ("isin", "eq", "ne", "gt", "ge", "lt", "le", "and", "or",
              "isnotnull", "isnull"):
        return BooleanType()
    if op == "transform":
        return ArrayType()
    if op == "cast":
        return _dtype_to_type(node._args[1])
    if op == "when":
        return _infer_type(node._args[1], field_map)
    if op == "when_otherwise":
        return _infer_type(node._args[0], field_map)
    if op in ("length", "size"):
        return IntegerType()
    if op == "expr":
        sql = str(node._args[0]).lower()
        if "try_to_date" in sql or "as date" in sql:
            return DateType()
        if "try_divide" in sql:
            return DoubleType()
        if "try_cast" in sql or "cast(" in sql:
            if "as double" in sql or "as float" in sql or "as decimal" in sql:
                return DoubleType()
            if "as bigint" in sql or "as long" in sql:
                return LongType()
            if "as boolean" in sql or "as bool" in sql:
                return BooleanType()
            if "as int" in sql:
                return IntegerType()
        return StringType()
    if op == "coalesce":
        return _infer_type(node._args[0], field_map) if node._args else NullType()
    if op == "concat_ws":
        return StringType()
    if op in ("row_number", "row_number_over"):
        return IntegerType()
    if op in ("desc", "asc"):
        return _infer_type(node._args[0], field_map)
    return StructType()


def _validate_refs(node, columns):
    if isinstance(node, _BoundColumn) or not isinstance(node, _FakeColumn):
        return
    if node._op == "col" and columns:
        top = str(node._args[0]).strip("`").split(".")[0]
        if top not in columns:
            raise AssertionError(
                f"fake AnalysisException: cannot resolve {node._args[0]!r} "
                f"given columns {columns}")
    if node._op == "expr" and columns:
        sql = str(node._args[0])
        match = _TRY_TO_DATE_RE.match(sql.strip()) or _TRY_CAST_RE.match(
            sql.strip())
        if match:
            token = match.group(1).strip()
            if not token.startswith("'"):
                top = token.split(".")[0].strip().strip("`")
                if top and top not in columns:
                    raise AssertionError(
                        f"fake AnalysisException: cannot resolve {token!r} "
                        f"given columns {columns}")
        return
    for arg in node._args:
        if isinstance(arg, _FakeColumn):
            _validate_refs(arg, columns)


def _tree_ops(node):
    ops = []
    if isinstance(node, _FakeColumn):
        ops.append(node._op)
        for arg in node._args:
            ops.extend(_tree_ops(arg))
    return ops


def _window_col_name(item) -> str:
    if isinstance(item, str):
        return item.strip("`")
    if isinstance(item, _FakeColumn):
        if item._op in ("desc", "asc") and item._args:
            return _window_col_name(item._args[0])
        if item._op == "col" and item._args:
            return str(item._args[0]).strip("`").split(".")[0]
    return str(item)


def _window_ranks(spec, rows) -> list[int]:
    """Partition ``row_number()`` over a fake window spec (stable ties)."""
    partition_names = [_window_col_name(c) for c in getattr(spec, "partition_cols", ())]
    order_specs = []
    for item in getattr(spec, "order_cols", ()):
        descending = isinstance(item, _FakeColumn) and item._op == "desc"
        order_specs.append((_window_col_name(item), descending))

    def compare(i, j):
        for col_name, descending in order_specs:
            left, right = rows[i].get(col_name), rows[j].get(col_name)
            if left is None and right is None:
                continue
            if left is None:
                result = -1
            elif right is None:
                result = 1
            elif left == right:
                continue
            else:
                result = -1 if left < right else 1
            return -result if descending else result
        return i - j  # stable: earlier input wins an exact tie

    groups: dict[str, list[int]] = {}
    for idx, row in enumerate(rows):
        key = json.dumps([row.get(n) for n in partition_names],
                         default=str, sort_keys=True)
        groups.setdefault(key, []).append(idx)
    from functools import cmp_to_key

    ranks = [0] * len(rows)
    for indices in groups.values():
        for rank, idx in enumerate(sorted(indices, key=cmp_to_key(compare)), start=1):
            ranks[idx] = rank
    return ranks


class _FakeWriter:
    def __init__(self, df):
        self._df = df
        self._mode = "append"

    def format(self, *args, **kwargs):
        return self

    def mode(self, mode):
        self._mode = mode
        return self

    def option(self, *args, **kwargs):
        return self

    def saveAsTable(self, table):
        assert self._df._spark is not None, "fake DF without Spark cannot write"
        self._df._spark._save_table(table, self._df, self._mode)
        return self


class _FakeDataFrame:
    def __init__(self, rows=None, fields=None, spark=None):
        self._rows = [dict(r) for r in (rows or [])]
        if fields is None:
            keys = list(self._rows[0]) if self._rows else []
            fields = [_field(k) for k in keys]
        self._fields = list(fields)
        self._spark = spark

    @property
    def columns(self):
        return [f.name for f in self._fields]

    @property
    def schema(self):
        return StructType(self._fields)

    @property
    def write(self):
        return _FakeWriter(self)

    def _new(self, rows, fields):
        return _FakeDataFrame(rows, fields, spark=self._spark)

    def _field_map(self):
        return {f.name: f.dataType for f in self._fields}

    def isEmpty(self):
        return not self._rows

    def count(self):
        return len(self._rows)

    def withColumn(self, name, node):
        field_map = self._field_map()
        fields = list(self._fields)
        dtype = _infer_type(node, field_map)
        if name in field_map:
            fields = [_field(f.name, dtype) if f.name == name else f for f in fields]
        else:
            fields.append(_field(name, dtype))
        if isinstance(node, _FakeColumn) and node._op == "row_number_over":
            ranks = _window_ranks(node._args[1], self._rows)
            rows = []
            for row, rank in zip(self._rows, ranks, strict=True):
                new_row = dict(row)
                new_row[name] = rank
                rows.append(new_row)
            return self._new(rows, fields)
        rows = []
        for row in self._rows:
            new_row = dict(row)
            new_row[name] = _eval(node, row)
            rows.append(new_row)
        return self._new(rows, fields)

    def withColumnRenamed(self, old, new):
        fields = [_field(new if f.name == old else f.name, f.dataType)
                  for f in self._fields]
        rows = [{(new if k == old else k): v for k, v in row.items()}
                for row in self._rows]
        return self._new(rows, fields)

    def select(self, *cols):
        if len(cols) == 1 and isinstance(cols[0], (list, tuple)):
            cols = tuple(cols[0])
        field_map = self._field_map()
        fields, names = [], []
        for col in cols:
            if isinstance(col, str):
                if self.columns and col not in self.columns:
                    raise AssertionError(
                        f"fake AnalysisException: cannot resolve {col!r} "
                        f"given columns {self.columns}")
                names.append(col)
                fields.append(_field(col, field_map.get(col, StringType())))
            else:
                _validate_refs(col, self.columns)
                name = _expr_name(col)
                names.append(name)
                fields.append(_field(name, _infer_type(col, field_map)))
        rows = []
        for row in self._rows:
            rows.append({
                name: (_lookup(row, col) if isinstance(col, str) else _eval(col, row))
                for name, col in zip(names, cols, strict=True)
            })
        return self._new(rows, fields)

    def filter(self, predicate):
        _validate_refs(predicate, self.columns)
        return self._new([r for r in self._rows if _eval(predicate, r)], self._fields)

    def dropDuplicates(self, subset=None):
        keys = [subset] if isinstance(subset, str) else list(subset or self.columns)
        seen, rows = set(), []
        for row in self._rows:
            marker = json.dumps([row.get(k) for k in keys], default=str, sort_keys=True)
            if marker not in seen:
                seen.add(marker)
                rows.append(row)
        return self._new(rows, self._fields)

    def distinct(self):
        return self.dropDuplicates(None)

    def join(self, other, on=None, how="inner"):
        key = on[0] if isinstance(on, (list, tuple)) else on
        if how == "left_anti":
            other_keys = {json.dumps(r.get(key), default=str) for r in other._rows}
            rows = [r for r in self._rows
                    if json.dumps(r.get(key), default=str) not in other_keys]
            return self._new(rows, self._fields)
        rows = []
        for row in self._rows:
            for other_row in other._rows:
                if row.get(key) == other_row.get(key):
                    merged = dict(row)
                    merged.update({f"{key}_r": v for k, v in other_row.items()
                                   if k not in merged})
                    rows.append(merged)
        return self._new(rows, self._fields)

    def drop(self, *cols, columns=None):
        names = list(columns or [])
        for col in cols:
            names.extend(col if isinstance(col, (list, tuple)) else [col])
        fields = [f for f in self._fields if f.name not in names]
        rows = [{k: v for k, v in row.items() if k not in names} for row in self._rows]
        return self._new(rows, fields)


class _FakeCatalog:
    def __init__(self, spark):
        self._spark = spark

    def tableExists(self, name):
        return name in self._spark.tables


class _FakeReader:
    def __init__(self, spark):
        self._spark = spark

    def _lines(self, path):
        source = path.rstrip("/").split("/")[-2]
        return self._spark.text_lines.get(source, [])

    def text(self, path):
        rows = [{"value": line} for line in self._lines(path)]
        return _FakeDataFrame(rows, [_field("value")], spark=self._spark)

    def json(self, path):
        rows = [json.loads(line) for line in self._lines(path) if line.strip()]
        columns = list(dict.fromkeys(k for row in rows for k in row))
        return _FakeDataFrame(rows, [_field(c) for c in columns], spark=self._spark)


class _FakeSpark:
    def __init__(self, text_lines=None):
        self.tables: dict[str, _FakeDataFrame] = {}
        self.sql_calls: list[str] = []
        self.text_lines = text_lines or {}
        self.catalog = _FakeCatalog(self)
        self.read = _FakeReader(self)

    def sql(self, stmt):
        self.sql_calls.append(stmt)
        # Minimal DELETE execution (batch-scoped) so idempotency tests can
        # verify a re-run does not re-append rows: statements of the form
        # ``DELETE FROM <table> WHERE batch_id = '<id>'`` drop that batch's
        # rows from the stored fake table, mirroring Delta semantics.
        delete_match = re.search(
            r"DELETE\s+FROM\s+([\w.]+)\s+WHERE\s+batch_id\s*=\s*'([^']*)'",
            stmt, re.I)
        if delete_match and delete_match.group(1) in self.tables:
            stored = self.tables[delete_match.group(1)]
            kept = [r for r in stored._rows
                    if r.get("batch_id") != delete_match.group(2)]
            self.tables[delete_match.group(1)] = _FakeDataFrame(
                kept, stored._fields, spark=self)
            return _FakeDataFrame([], [], spark=self)
        match = re.search(r"CREATE TABLE IF NOT EXISTS\s+([\w.]+)\s*\((.*?)\)\s+USING",
                          stmt, re.S | re.I)
        if match and match.group(1) not in self.tables:
            fields = []
            for part in match.group(2).split(","):
                tokens = part.split()
                if len(tokens) >= 2:
                    fields.append(_field(tokens[0].strip("`"), tokens[1]))
            self.tables[match.group(1)] = _FakeDataFrame([], fields, spark=self)
        return _FakeDataFrame([], [], spark=self)

    def table(self, name):
        if name not in self.tables:
            raise AssertionError(f"fake spark table missing: {name}")
        stored = self.tables[name]
        return _FakeDataFrame(stored._rows, stored._fields, spark=self)

    def createDataFrame(self, data, schema=None):
        if isinstance(schema, str):
            fields = [_field(*part.split()[:2]) for part in schema.split(",")
                      if part.strip()]
        elif schema is not None:
            fields = list(schema.fields)
        else:
            fields = [_field(k) for k in data[0]] if data else []
        columns = [f.name for f in fields]
        rows = [dict(r) if isinstance(r, dict) else dict(zip(columns, r, strict=True))
                for r in data]
        return _FakeDataFrame(rows, fields, spark=self)

    def _save_table(self, name, df, mode):
        stored = _FakeDataFrame(df._rows, df._fields, spark=self)
        if mode == "append" and name in self.tables:
            existing = self.tables[name]
            self.tables[name] = _FakeDataFrame(
                [*existing._rows, *stored._rows], existing._fields, spark=self)
        else:
            self.tables[name] = stored


class _FakeBuilder:
    def getOrCreate(self):
        if _FakeSparkSession._instance is None:
            _FakeSparkSession._instance = _FakeSpark()
        return _FakeSparkSession._instance


class _FakeSparkSession:
    _instance = None
    builder = _FakeBuilder()


@contextmanager
def _fake_spark_env(spark: _FakeSpark):
    """Install fake ``pyspark`` modules for the duration of a test."""
    functions = _make_functions()
    sql_mod = ModuleType("pyspark.sql")
    sql_mod.functions = functions  # type: ignore[attr-defined]
    sql_mod.SparkSession = _FakeSparkSession  # type: ignore[attr-defined]
    sql_mod.Window = _FakeWindow  # type: ignore[attr-defined]
    func_mod = ModuleType("pyspark.sql.functions")
    func_mod.__dict__.update(vars(functions))
    top = ModuleType("pyspark")
    top.sql = sql_mod  # type: ignore[attr-defined]
    modules = {"pyspark": top, "pyspark.sql": sql_mod,
               "pyspark.sql.functions": func_mod}
    saved = {k: sys.modules.get(k) for k in modules}
    sys.modules.update(modules)
    _FakeSparkSession._instance = spark
    try:
        yield SimpleNamespace(F=functions, spark=spark)
    finally:
        _FakeSparkSession._instance = None
        for key, value in saved.items():
            if value is None:
                sys.modules.pop(key, None)
            else:
                sys.modules[key] = value


def _df(rows, *specs, spark=None) -> _FakeDataFrame:
    return _FakeDataFrame(rows, [_field(name, dtype) for name, dtype in specs],
                          spark=spark)


def _bronze_df(lines, spark=None) -> _FakeDataFrame:
    rows = [{"_batch_id": BATCH, "_raw_payload": line} for line in lines]
    return _df(rows, ("_batch_id", StringType), ("_ingested_at", TimestampType),
               ("_source", StringType), ("_payload_hash", StringType),
               ("_raw_payload", StringType), spark=spark)


def _table_rows(spark: _FakeSpark, name: str):
    return [dict(r) for r in spark.table(name)._rows]


def _ddl_columns(stmt: str):
    match = re.search(r"\((.*?)\)\s+USING", stmt, re.S)
    assert match is not None, stmt
    return [part.split()[0].strip("`") for part in match.group(1).split(",")
            if part.strip()]


# --------------------------------------------------------------------------- #
# Bronze
# --------------------------------------------------------------------------- #
def test_payload_hash_expr_never_wraps_string_in_to_json():
    with _fake_spark_env(_FakeSpark()):
        expr = payload_hash_expr()
        string_df = _df([], ("_raw_payload", StringType))
        expr_from_df = payload_hash_expr(string_df)
    for candidate in (expr, expr_from_df):
        assert candidate._op == "sha2"
        assert candidate._args[0]._op == "col"
        assert "to_json" not in _tree_ops(candidate)


def test_add_audit_columns_text_payload_selects_exact_bronze_columns():
    line = '{"a": 1}'
    df = _df([{"_raw_payload": line, "extra": "drop-me"}],
             ("_raw_payload", StringType), ("extra", StringType))
    with _fake_spark_env(_FakeSpark()):
        out = add_audit_columns(df, BATCH, "hospitals")
    assert out.columns == list(BRONZE_COLUMNS)
    assert out._rows == [{
        "_raw_payload": line,
        "_batch_id": BATCH,
        "_ingested_at": _FIXED_TS,
        "_source": "hospitals",
        "_payload_hash": hashlib.sha256(line.encode()).hexdigest(),
    }]


def test_add_audit_columns_structured_df_serialises_payload_once():
    df = _df([{"id": "1", "name": "x"}], ("id", StringType), ("name", StringType))
    with _fake_spark_env(_FakeSpark()):
        out = ensure_raw_payload(df)
        audited = add_audit_columns(df, BATCH, "drug_recalls")
    payload = json.dumps({"id": "1", "name": "x"})
    assert out._rows[0]["_raw_payload"] == payload
    assert audited.columns == list(BRONZE_COLUMNS)
    assert audited._rows[0]["_payload_hash"] == \
        hashlib.sha256(payload.encode()).hexdigest()


def test_ensure_raw_payload_non_string_column_uses_to_json():
    df = _df([{"_raw_payload": {"a": 1}}], ("_raw_payload", StructType))
    with _fake_spark_env(_FakeSpark()):
        out = ensure_raw_payload(df)
    assert out._rows[0]["_raw_payload"] == '{"a": 1}'
    assert isinstance(out._field_map()["_raw_payload"], StringType)


def test_ensure_raw_payload_struct_with_string_fields_is_not_string():
    """A struct type whose DDL mentions string fields is still not STRING."""

    class _StringyStruct:
        def simpleString(self):  # noqa: N802 - mirrors Spark DataType API
            return "struct<a string>"

    df = _FakeDataFrame([{"_raw_payload": {"a": "x"}}],
                        [_StructField("_raw_payload", _StringyStruct())])
    with _fake_spark_env(_FakeSpark()):
        out = ensure_raw_payload(df)
    assert out._rows[0]["_raw_payload"] == '{"a": "x"}'


def test_ensure_raw_payload_value_column_is_trimmed():
    df = _df([{"value": '  {"a": 1}  '}], ("value", StringType))
    with _fake_spark_env(_FakeSpark()):
        out = ensure_raw_payload(df)
    assert out._rows[0]["_raw_payload"] == '{"a": 1}'


def test_ingest_batch_no_columns_returns_zero_without_write():
    spark = _FakeSpark()
    with _fake_spark_env(spark):
        assert ingest_batch(spark, _FakeDataFrame([], []), CATALOG,
                            "hospitals", BATCH) == 0
    assert spark.tables == {}
    assert spark.sql_calls == []


def test_ingest_batch_empty_and_blank_only_files_return_zero():
    for lines in ([], ["", "   "]):
        spark = _FakeSpark()
        df = _df([{"_raw_payload": line} for line in lines],
                 ("_raw_payload", StringType))
        with _fake_spark_env(spark):
            assert ingest_batch(spark, df, CATALOG, "hospitals", BATCH) == 0
        assert spark.tables == {}
        assert spark.sql_calls == []


def test_ingest_batch_dedupes_within_and_across_batches():
    spark = _FakeSpark()
    lines = ['{"a": 1}', '{"a": 1}', '{"b": 2}']
    df = _df([{"_raw_payload": line} for line in lines],
             ("_raw_payload", StringType), spark=spark)
    table = f"{CATALOG}.bronze.raw_hospitals"
    with _fake_spark_env(spark):
        assert ingest_batch(spark, df, CATALOG, "hospitals", BATCH) == 2
        # Re-running the same batch is a no-op returning the stored count.
        assert ingest_batch(spark, df, CATALOG, "hospitals", BATCH) == 2
        # Same payloads under a new batch id insert nothing new.
        assert ingest_batch(spark, df, CATALOG, "hospitals", "b-other") == 0
    rows = _table_rows(spark, table)
    assert [r["_raw_payload"] for r in rows] == ['{"a": 1}', '{"b": 2}']
    assert spark.table(table).columns == list(BRONZE_COLUMNS)


def test_bronze_ddl_matches_bronze_columns():
    ddl = bronze_ddl(CATALOG)
    creates = [s for s in ddl if "CREATE TABLE" in s]
    assert len(creates) == 3
    for stmt in creates:
        assert _ddl_columns(stmt) == list(BRONZE_COLUMNS)
        assert "CLUSTER BY (_batch_id)" in stmt


# --------------------------------------------------------------------------- #
# Silver
# --------------------------------------------------------------------------- #
def test_from_json_schema_ddl_angles_balanced():
    for ddl in (ADVERSE_EVENT_SCHEMA_DDL, DRUG_RECALL_SCHEMA_DDL, HOSPITAL_SCHEMA_DDL):
        assert ddl.count("<") == ddl.count(">")


def test_flatten_adverse_parses_raw_payload():
    bad = adverse_payload(safety_id="TEST-BAD")
    bad["patient"]["drug"] = [{"drugcharacterization": "1"}]
    lines = [json.dumps(adverse_payload()), json.dumps(bad), "{not json"]
    with _fake_spark_env(_FakeSpark()):
        out = flatten_adverse(_bronze_df(lines))
    assert out.columns == ["safety_report_id", "event_date", "drug_name",
                           "reactions", "primary_reaction", "is_serious",
                           "seriousness_death", "patient_sex", "reporter_country"]
    good, missing_drug, malformed = out._rows
    assert good == {
        "safety_report_id": "TEST-1", "event_date": date(2026, 12, 1),
        "drug_name": "TESTDRUG", "reactions": ["NAUSEA"],
        "primary_reaction": "NAUSEA", "is_serious": True,
        "seriousness_death": False, "patient_sex": "2", "reporter_country": "US",
    }
    assert missing_drug["drug_name"] is None  # flows to DQ quarantine
    assert malformed["safety_report_id"] is None  # permissive null struct
    assert isinstance(out._field_map()["event_date"], DateType)
    assert isinstance(out._field_map()["is_serious"], BooleanType)
    assert isinstance(out._field_map()["reactions"], ArrayType)


def test_flatten_recalls_parses_raw_payload():
    with _fake_spark_env(_FakeSpark()):
        out = flatten_recalls(_bronze_df([json.dumps(recall_payload())]))
    row = out._rows[0]
    assert row["recall_number"] == "D-001-2026"
    assert row["event_date"] == date(2026, 12, 1)
    assert row["initiation_date"] == date(2026, 11, 15)
    assert row["state"] == "CA"
    assert isinstance(out._field_map()["event_date"], DateType)


def test_flatten_hospitals_parses_raw_payload_and_rating():
    lines = [json.dumps(hospital_payload()),
             json.dumps(hospital_payload(fid="654321", rating="Not Available"))]
    with _fake_spark_env(_FakeSpark()):
        out = flatten_hospitals(_bronze_df(lines))
    good, unrated = out._rows
    assert good["facility_id"] == "123456"
    assert good["overall_rating"] == 4
    assert good["state"] == "CA"
    assert unrated["overall_rating"] is None
    assert isinstance(out._field_map()["overall_rating"], IntegerType)


def _pydantic_line(model_cls, payload) -> str:
    """Serialize exactly like the Databricks-mode client uploads to Bronze.

    ``fetch_all_sources`` uses ``model_dump(by_alias=True, mode="json")``
    and ``to_ndjson_bytes`` writes one such dict per NDJSON line. Pydantic
    serializes by field name (``validation_alias`` is not a serialization
    alias), so these lines carry snake_case keys -- the live-run shape
    that used to quarantine every row.
    """
    dumped = model_cls.model_validate(payload).model_dump(
        by_alias=True, mode="json")
    return json.dumps(dumped)


def test_flatten_adverse_parses_pydantic_serialized_payload():
    line = _pydantic_line(AdverseEventRaw, adverse_payload())
    dumped = json.loads(line)
    # The serialized shape Silver must handle (properties are not dumped).
    assert dumped["safety_report_id"] == "TEST-1"
    assert dumped["receive_date"] == "2026-12-01"
    assert dumped["seriousness_death"] == "0"
    assert dumped["reporter_country"] is None
    assert dumped["primarysource"]["reportercountry"] == "US"
    assert "drug_name" not in dumped
    with _fake_spark_env(_FakeSpark()):
        out = flatten_adverse(_bronze_df([line]))
    (row,) = out._rows
    assert row == {
        "safety_report_id": "TEST-1", "event_date": date(2026, 12, 1),
        "drug_name": "TESTDRUG", "reactions": ["NAUSEA"],
        "primary_reaction": "NAUSEA", "is_serious": True,
        "seriousness_death": False, "patient_sex": "2", "reporter_country": "US",
    }
    # The entrypoint DQ filter must pass this row (not quarantine it).
    assert row["safety_report_id"] and row["drug_name"] and row["event_date"]


def test_flatten_recalls_parses_pydantic_serialized_payload():
    line = _pydantic_line(EnforcementRaw, recall_payload())
    dumped = json.loads(line)
    assert dumped["initiation_date"] == "2026-11-15"
    assert "recall_initiation_date" not in dumped
    with _fake_spark_env(_FakeSpark()):
        out = flatten_recalls(_bronze_df([line]))
    (row,) = out._rows
    assert row["recall_number"] == "D-001-2026"
    assert row["event_date"] == date(2026, 12, 1)
    assert row["initiation_date"] == date(2026, 11, 15)
    assert row["classification"] == "Class II"
    assert row["state"] == "CA"
    assert row["recall_number"] and row["event_date"]


def test_flatten_hospitals_parses_pydantic_serialized_payload():
    line = _pydantic_line(HospitalRaw, hospital_payload())
    dumped = json.loads(line)
    assert dumped["facility_id"] == "123456"
    assert dumped["overall_rating"] == 4
    assert "Facility ID" not in dumped
    with _fake_spark_env(_FakeSpark()):
        out = flatten_hospitals(_bronze_df([line]))
    (row,) = out._rows
    assert row["facility_id"] == "123456"
    assert row["facility_name"] == "Example General Hospital"
    assert row["city"] == "Example City"
    assert row["state"] == "CA"
    assert row["zip_code"] == "90001"
    assert row["county"] == "Example County"
    assert row["hospital_type"] == "Acute Care Hospitals"
    assert row["hospital_owner"] == "Voluntary non-profit - Private"
    assert row["emergency_service"] == "Yes"
    assert row["overall_rating"] == 4
    assert row["facility_id"] and row["facility_name"] and len(row["state"]) == 2


def test_flatten_adverse_drug_name_top_level_variants():
    # Defensive alternates alongside the real nested shape: a producer
    # that serializes the property (or a plain ``drugs`` list) must work.
    top_level = {"safety_report_id": "S-TOP", "receive_date": "2026-12-01",
                 "serious": "0", "drug_name": "topdrug"}
    drugs_list = {"safetyreportid": "S-LIST", "receivedate": "20261201",
                  "serious": "0", "drugs": ["listdrug"]}
    with _fake_spark_env(_FakeSpark()):
        out = flatten_adverse(_bronze_df(
            [json.dumps(top_level), json.dumps(drugs_list)]))
    assert [r["drug_name"] for r in out._rows] == ["TOPDRUG", "LISTDRUG"]


# --------------------------------------------------------------------------- #
# ANSI safety: try_to_date / try_cast (Databricks Serverless ANSI mode)
# --------------------------------------------------------------------------- #
def test_ansi_safe_date_helper_parses_iso_compact_and_malformed_to_none():
    values = ["2026-12-02", "20261202", "2026-12-01", "", None,
              "not-a-date", "2026/12/02", "2026-13-01", "20261301"]
    df = _df([{"d": v} for v in values], ("d", StringType))
    with _fake_spark_env(_FakeSpark()) as env:
        out_str = df.select(_ansi_safe_date("d").alias("event_date"))
        out_col = df.select(_ansi_safe_date(env.F.col("d")).alias("event_date"))
    expected = [date(2026, 12, 2), date(2026, 12, 2), date(2026, 12, 1),
                None, None, None, None, None, None]
    assert [r["event_date"] for r in out_str._rows] == expected
    assert [r["event_date"] for r in out_col._rows] == expected
    assert isinstance(out_str._field_map()["event_date"], DateType)


def test_fake_strict_to_date_mimics_reported_ansi_crash():
    """The reported failure: ISO text parsed with a compact format.

    The fake's strict ``to_date`` raises CANNOT_PARSE_TIMESTAMP exactly as
    Serverless did for ``silver_drug_recalls``; the ANSI-safe helper parses
    the same value cleanly (and returns NULL, not an error, when malformed).
    """
    df = _df([{"d": "2026-12-02"}], ("d", StringType))
    with _fake_spark_env(_FakeSpark()) as env:
        with pytest.raises(AssertionError, match="CANNOT_PARSE_TIMESTAMP"):
            df.select(env.F.to_date(env.F.col("d"), "yyyyMMdd").alias("x"))
        out = df.select(_ansi_safe_date("d").alias("event_date"))
    assert out._rows == [{"event_date": date(2026, 12, 2)}]


def test_try_cast_helpers_int_and_double_return_none_on_malformed():
    df = _df([{"s": v} for v in ("4", " 5 ", "3.5", "Not Available", "", None)],
             ("s", StringType))
    with _fake_spark_env(_FakeSpark()):
        out_int = df.select(_try_cast_int("s").alias("n"))
        out_double = df.select(_try_cast_double("s").alias("n"))
        out_generic = df.select(_try_cast("s", "INT").alias("n"))
    assert [r["n"] for r in out_int._rows] == [4, 5, None, None, None, None]
    assert [r["n"] for r in out_double._rows] == [4.0, 5.0, 3.5, None, None, None]
    assert [r["n"] for r in out_generic._rows] == [4, 5, None, None, None, None]
    assert isinstance(out_int._field_map()["n"], IntegerType)
    assert isinstance(out_double._field_map()["n"], DoubleType)


def test_flatten_recalls_iso_dates_parse_and_malformed_become_none():
    # Regression for the live Serverless crash on silver_drug_recalls:
    # ISO report_date must parse (was CANNOT_PARSE_TIMESTAMP at index 4).
    iso = recall_payload()
    iso["report_date"] = "2026-12-02"
    iso["recall_initiation_date"] = "20261115"  # compact still fine, mixed
    bad = recall_payload(number="D-BAD-2026")
    bad["report_date"] = "2026/12/02"
    bad["recall_initiation_date"] = "garbage"
    with _fake_spark_env(_FakeSpark()):
        out = flatten_recalls(_bronze_df([json.dumps(iso), json.dumps(bad)]))
    good, malformed = out._rows
    assert good["event_date"] == date(2026, 12, 2)
    assert good["initiation_date"] == date(2026, 11, 15)
    # Malformed dates become NULL (quarantined by the DQ filter), not a crash.
    assert malformed["event_date"] is None
    assert malformed["initiation_date"] is None
    assert isinstance(out._field_map()["event_date"], DateType)


def test_flatten_adverse_iso_date_and_malformed_become_none():
    iso = adverse_payload()
    iso["receivedate"] = "2026-12-01"
    bad = adverse_payload(safety_id="TEST-BAD-DATE")
    bad["receivedate"] = "01-12-2026"
    with _fake_spark_env(_FakeSpark()):
        out = flatten_adverse(_bronze_df([json.dumps(iso), json.dumps(bad)]))
    assert out._rows[0]["event_date"] == date(2026, 12, 1)
    assert out._rows[1]["event_date"] is None


def test_flatten_adverse_serious_flags_use_try_cast():
    def payload(sid, serious, death):
        p = adverse_payload(safety_id=sid, serious=serious)
        p["seriousnessdeath"] = death
        return p

    lines = [json.dumps(payload("S-2", "2", "1")),
             json.dumps(payload("S-0", "0", "0")),
             json.dumps(payload("S-X", "abc", "yes"))]
    with _fake_spark_env(_FakeSpark()):
        out = flatten_adverse(_bronze_df(lines))
    flags = [(r["is_serious"], r["seriousness_death"]) for r in out._rows]
    # Malformed flags coalesce to False (never NULL, never an ANSI error).
    assert flags == [(True, True), (False, False), (False, False)]
    assert isinstance(out._field_map()["is_serious"], BooleanType)
    assert isinstance(out._field_map()["seriousness_death"], BooleanType)


def test_flatten_hospitals_rating_try_cast_and_domain_guard():
    ratings = ["5", "4", "Not Available", "abc", "", "9"]
    lines = [json.dumps(hospital_payload(fid=f"F{i}", rating=r))
             for i, r in enumerate(ratings)]
    with _fake_spark_env(_FakeSpark()):
        out = flatten_hospitals(_bronze_df(lines))
    # 1-5 domain preserved; malformed/out-of-domain ratings are NULL.
    assert [r["overall_rating"] for r in out._rows] == [5, 4, None, None, None, None]
    assert isinstance(out._field_map()["overall_rating"], IntegerType)


def test_silver_gold_main_sources_are_ansi_safe():
    root = Path(__file__).resolve().parents[1] / "src" / "transformations"
    silver_src = (root / "silver.py").read_text(encoding="utf-8")
    assert "F.to_date" not in silver_src
    assert "F.to_timestamp" not in silver_src
    assert "try_to_date({col_expr}, 'yyyy-MM-dd')" in silver_src
    assert "try_to_date({col_expr}, 'yyyyMMdd')" in silver_src
    assert "try_cast({col_expr} AS" in silver_src
    assert '.cast("int")' not in silver_src
    assert ".cast('int')" not in silver_src
    gold_src = (root / "gold.py").read_text(encoding="utf-8")
    assert "TRY_CAST(DATE_FORMAT(d, 'yyyyMMdd') AS INT)" in gold_src
    assert "TRY_DIVIDE(" in gold_src
    assert not re.search(r"(?<!TRY_)CAST\s*\(", gold_src)
    main_src = (root / "databricks_main.py").read_text(encoding="utf-8")
    assert "TRY_DIVIDE(SUM(overall_rating)" in main_src.replace("\n", " ") \
        or "TRY_DIVIDE(SUM(overall_rating)," in main_src
    assert "AVG(overall_rating)" not in main_src


def test_flatten_empty_bronze_rows_keep_full_schema():
    expectations = {
        flatten_adverse: ("safety_report_id", 9),
        flatten_recalls: ("recall_number", 13),
        flatten_hospitals: ("facility_id", 11),
    }
    with _fake_spark_env(_FakeSpark()):
        for flatten, (first_col, n_cols) in expectations.items():
            out = flatten(_bronze_df([]))
            assert out._rows == []
            assert out.columns[0] == first_col
            assert len(out.columns) == n_cols
            assert "event_date" not in out.columns or \
                isinstance(out._field_map()["event_date"], DateType)


def test_flatten_columnless_empty_df_returns_typed_empty():
    with _fake_spark_env(_FakeSpark()):
        for flatten in (flatten_adverse, flatten_recalls, flatten_hospitals):
            out = flatten(_FakeDataFrame([], []))
            assert out._rows == []
            assert out.columns  # full Silver schema, not zero columns


def test_flatten_legacy_parsed_frames_still_supported():
    adverse = _df(
        [adverse_payload()],
        ("safetyreportid", StringType), ("receivedate", StringType),
        ("serious", StringType), ("seriousnessdeath", StringType),
        ("primarysource", StructType), ("patient", StructType),
    )
    hospitals = _df(
        [hospital_payload()],
        ("Facility ID", StringType), ("Facility Name", StringType),
        ("Address", StringType), ("City", StringType), ("State", StringType),
        ("ZIP Code", StringType), ("County/Parish", StringType),
        ("Hospital Type", StringType), ("Hospital Ownership", StringType),
        ("Emergency Services", StringType),
        ("Hospital overall rating", StringType),
    )
    with _fake_spark_env(_FakeSpark()):
        ae_out = flatten_adverse(adverse)
        hosp_out = flatten_hospitals(hospitals)
    assert ae_out._rows[0]["drug_name"] == "TESTDRUG"
    assert ae_out._rows[0]["reactions"] == ["NAUSEA"]
    assert hosp_out._rows[0]["facility_id"] == "123456"
    assert hosp_out._rows[0]["overall_rating"] == 4


def test_silver_ddl_matches_flatten_outputs():
    ddl = silver_ddl(CATALOG)
    by_table = {re.search(r"IF NOT EXISTS [\w.]+\.(\w+)", s).group(1): s  # type: ignore[union-attr]
                for s in ddl if "CREATE TABLE" in s}
    staging = by_table["silver_hospitals_staging"]
    hospitals = by_table["silver_hospitals"]
    assert _ddl_columns(staging) == [*_ddl_columns(hospitals), "row_hash"]
    assert "ARRAY<STRING>" in by_table["silver_adverse_events"]
    for table in ("silver_adverse_events", "silver_drug_recalls",
                  "silver_hospitals", "silver_quarantine",
                  "silver_hospitals_scd2"):
        assert table in by_table


def test_scd2_merge_sql_uses_staging_source_with_row_hash():
    sql = "\n".join(scd2_merge_sql("healthcare_prod", "2026-12-11"))
    assert "MERGE INTO healthcare_prod.silver.silver_hospitals_scd2" in sql
    assert "USING healthcare_prod.silver.silver_hospitals_staging s" in sql
    assert "t.row_hash <> s.row_hash" in sql
    assert "is_current = FALSE" in sql
    custom = "\n".join(scd2_merge_sql("c", "2026-12-11",
                                     source_table="c.silver.custom_staging"))
    assert "USING c.silver.custom_staging s" in custom


# --------------------------------------------------------------------------- #
# Gold
# --------------------------------------------------------------------------- #
def test_build_gold_dim_date_guards_empty_bounds():
    spark = _FakeSpark()
    build_gold(spark, CATALOG)
    joined = "\n".join(spark.sql_calls)
    assert "WITH bounds AS" in joined
    assert "lo IS NOT NULL AND hi IS NOT NULL" in joined
    assert "iso_weekday" in joined
    for table in ("dim_hospital", "dim_drug", "dim_date",
                  "fact_adverse_events_daily", "fact_drug_recalls"):
        assert f"CREATE OR REPLACE TABLE {CATALOG}.gold.{table}" in joined
    assert "CLUSTER BY" in "\n".join(gold_ddl(CATALOG))
    # ANSI-safe numeric handling: TRY_CAST for the date key (no bare CAST)
    # and TRY_DIVIDE-guarded serious_pct, so 0-row inputs cannot raise
    # DIVIDE_BY_ZERO or a cast error.
    assert "TRY_CAST(DATE_FORMAT(d, 'yyyyMMdd') AS INT)" in joined
    assert "TRY_DIVIDE(" in joined
    assert "serious_pct" in joined
    assert not re.search(r"(?<!TRY_)CAST\s*\(", joined)


# --------------------------------------------------------------------------- #
# Entrypoint helpers + end-to-end (fake Spark)
# --------------------------------------------------------------------------- #
def test_read_raw_ndjson_trims_filters_and_handles_empty_file():
    spark = _FakeSpark(text_lines={"hospitals": ["", "  ", ' {"a": 1} ', '{"b": 2}']})
    empty = _FakeSpark(text_lines={"hospitals": []})
    with _fake_spark_env(spark):
        out = databricks_main._read_raw_ndjson(
            spark, "/Volumes/x/landing/raw_files/hospitals/b1.ndjson")
    assert out.columns == ["_raw_payload"]
    assert [r["_raw_payload"] for r in out._rows] == ['{"a": 1}', '{"b": 2}']
    with _fake_spark_env(empty):
        empty_out = databricks_main._read_raw_ndjson(
            empty, "/Volumes/x/landing/raw_files/hospitals/b1.ndjson")
    assert empty_out.columns == ["_raw_payload"]
    assert empty_out.isEmpty()


def _main_argv(batch_id):
    return ["--catalog", CATALOG, "--batch-id", batch_id,
            "--batch-date", "2026-12-11",
            "--landing-volume", f"/Volumes/{CATALOG}/landing/raw_files"]


def test_main_empty_hospitals_batch_succeeds_and_skips_merge(capsys):
    bad = adverse_payload(safety_id="TEST-BAD")
    bad["patient"]["drug"] = [{"drugcharacterization": "1"}]
    spark = _FakeSpark(text_lines={
        "adverse_events": [json.dumps(adverse_payload()), json.dumps(bad)],
        "drug_recalls": [json.dumps(recall_payload())],
        "hospitals": [],  # CMS 403 upstream -> 0-byte landing file
    })
    with _fake_spark_env(spark):
        assert databricks_main.main(_main_argv("b-empty")) == 0
    assert '"status": "success"' in capsys.readouterr().out

    hospitals_bronze = spark.table(f"{CATALOG}.bronze.raw_hospitals")
    assert hospitals_bronze.columns == list(BRONZE_COLUMNS)
    assert hospitals_bronze.isEmpty()
    assert len(_table_rows(spark, f"{CATALOG}.bronze.raw_adverse_events")) == 2

    silver_hospitals = spark.table(f"{CATALOG}.silver.silver_hospitals")
    assert silver_hospitals.isEmpty()
    assert "facility_id" in silver_hospitals.columns
    assert len(_table_rows(spark, f"{CATALOG}.silver.silver_adverse_events")) == 1
    assert len(_table_rows(spark, f"{CATALOG}.silver.silver_drug_recalls")) == 1

    quarantine = _table_rows(spark, f"{CATALOG}.silver.silver_quarantine")
    assert [r["natural_key"] for r in quarantine] == ["TEST-BAD"]
    assert json.loads(quarantine[0]["payload_json"])["safety_report_id"] == "TEST-BAD"

    dq = _table_rows(spark, f"{CATALOG}.ops.ops_dq_results")
    assert {(r["source"], r["rows_in"], r["rows_passed"], r["rows_failed"])
            for r in dq} == {
        ("adverse_events", 2, 1, 1), ("drug_recalls", 1, 1, 0),
        ("hospitals", 0, 0, 0)}

    merged = [s for s in spark.sql_calls if "MERGE INTO" in s]
    assert merged == []  # SCD2 skipped cleanly on the empty hospitals batch
    assert any("INSERT INTO" in s and "gold_exec_kpis" in s
               for s in spark.sql_calls)
    assert any("lo IS NOT NULL" in s for s in spark.sql_calls)
    kpi_sql = next(s for s in spark.sql_calls
                   if "INSERT INTO" in s and "gold_exec_kpis" in s)
    kpi_norm = " ".join(kpi_sql.split())
    # avg_hospital_rating is a TRY_DIVIDE-guarded ratio: empty hospitals
    # give COUNT(overall_rating)=0 -> NULL -> COALESCE 0, no DIVIDE_BY_ZERO.
    assert "TRY_DIVIDE(SUM(overall_rating), COUNT(overall_rating))" in kpi_norm
    assert "AVG(overall_rating)" not in kpi_norm


def test_main_nonempty_hospitals_runs_scd2_merge(capsys):
    spark = _FakeSpark(text_lines={
        "adverse_events": [json.dumps(adverse_payload())],
        "drug_recalls": [json.dumps(recall_payload())],
        "hospitals": [json.dumps(hospital_payload())],
    })
    with _fake_spark_env(spark):
        assert databricks_main.main(_main_argv("b-full")) == 0
    assert '"status": "success"' in capsys.readouterr().out

    merged = [s for s in spark.sql_calls if "MERGE INTO" in s]
    assert len(merged) == 2
    assert all("silver_hospitals_staging" in s for s in merged)

    hospitals = _table_rows(spark, f"{CATALOG}.silver.silver_hospitals")
    assert [r["facility_id"] for r in hospitals] == ["123456"]
    assert "row_hash" not in hospitals[0]  # only staging carries the hash
    staging = _table_rows(spark, f"{CATALOG}.silver.silver_hospitals_staging")
    assert len(staging[0]["row_hash"]) == 64
    assert _table_rows(spark, f"{CATALOG}.silver.silver_quarantine") == []


def test_main_iso_recall_dates_parse_and_malformed_quarantined(capsys):
    """End-to-end regression for the live silver_drug_recalls crash."""
    iso = recall_payload()
    iso["report_date"] = "2026-12-02"  # ISO format that crashed Serverless
    iso["recall_initiation_date"] = "2026-11-15"
    bad = recall_payload(number="D-BAD-2026")
    bad["report_date"] = "not-a-date"
    spark = _FakeSpark(text_lines={
        "adverse_events": [json.dumps(adverse_payload())],
        "drug_recalls": [json.dumps(iso), json.dumps(bad)],
        "hospitals": [],
    })
    with _fake_spark_env(spark):
        assert databricks_main.main(_main_argv("b-iso")) == 0
    assert '"status": "success"' in capsys.readouterr().out
    recalls = _table_rows(spark, f"{CATALOG}.silver.silver_drug_recalls")
    assert [r["recall_number"] for r in recalls] == ["D-001-2026"]
    assert recalls[0]["event_date"] == date(2026, 12, 2)
    assert recalls[0]["initiation_date"] == date(2026, 11, 15)
    quarantine = _table_rows(spark, f"{CATALOG}.silver.silver_quarantine")
    assert [r["natural_key"] for r in quarantine] == ["D-BAD-2026"]
    dq = _table_rows(spark, f"{CATALOG}.ops.ops_dq_results")
    assert {(r["source"], r["rows_in"], r["rows_passed"]) for r in dq} \
        >= {("drug_recalls", 2, 1)}


def test_main_pydantic_serialized_batch_not_quarantined(capsys):
    """Live-run regression: Bronze NDJSON is Pydantic-serialized, and every
    row of it used to land in quarantine (Silver 0 rows) because the
    ``from_json`` paths expected raw-API keys only."""
    spark = _FakeSpark(text_lines={
        "adverse_events": [_pydantic_line(AdverseEventRaw, adverse_payload())],
        "drug_recalls": [_pydantic_line(EnforcementRaw, recall_payload())],
        "hospitals": [_pydantic_line(HospitalRaw, hospital_payload())],
    })
    with _fake_spark_env(spark):
        assert databricks_main.main(_main_argv("b-pydantic")) == 0
    assert '"status": "success"' in capsys.readouterr().out

    adverse = _table_rows(spark, f"{CATALOG}.silver.silver_adverse_events")
    assert [r["safety_report_id"] for r in adverse] == ["TEST-1"]
    assert adverse[0]["drug_name"] == "TESTDRUG"
    assert adverse[0]["reporter_country"] == "US"
    recalls = _table_rows(spark, f"{CATALOG}.silver.silver_drug_recalls")
    assert [r["recall_number"] for r in recalls] == ["D-001-2026"]
    assert recalls[0]["initiation_date"] == date(2026, 11, 15)
    hospitals = _table_rows(spark, f"{CATALOG}.silver.silver_hospitals")
    assert [r["facility_id"] for r in hospitals] == ["123456"]
    assert hospitals[0]["overall_rating"] == 4
    assert _table_rows(spark, f"{CATALOG}.silver.silver_quarantine") == []

    dq = _table_rows(spark, f"{CATALOG}.ops.ops_dq_results")
    assert {(r["source"], r["rows_in"], r["rows_passed"], r["rows_failed"])
            for r in dq} == {
        ("adverse_events", 1, 1, 0), ("drug_recalls", 1, 1, 0),
        ("hospitals", 1, 1, 0)}

    # KPI write: clean non-null metric set, percentages guarded/coalesced,
    # and the batch-scoped DELETE precedes the INSERT (idempotent re-run).
    kpi_sql = next(s for s in spark.sql_calls
                   if "INSERT INTO" in s and "gold_exec_kpis" in s)
    kpi_norm = " ".join(kpi_sql.split())
    for metric in ("adverse_events_total", "serious_adverse_events",
                   "serious_pct", "drug_recalls_total", "class_i_recalls",
                   "hospitals_total", "avg_hospital_rating",
                   "quarantined_rows", "dq_pass_rate_pct"):
        assert f"'{metric}'" in kpi_norm, metric
    assert "COALESCE(TRY_DIVIDE(100.0 * COUNT_IF(is_serious), COUNT(*)), 0)" \
        in kpi_norm
    assert "COALESCE(TRY_DIVIDE(100.0 * SUM(rows_passed), SUM(rows_in)), 0)" \
        in kpi_norm
    for table in ("ops.ops_dq_results", "silver.silver_quarantine",
                  "gold.gold_exec_kpis"):
        assert any(f"DELETE FROM {CATALOG}.{table} "
                   f"WHERE batch_id = 'b-pydantic'" in s
                   for s in spark.sql_calls), table
    delete_at = next(i for i, s in enumerate(spark.sql_calls)
                     if "DELETE FROM" in s and "gold_exec_kpis" in s)
    insert_at = spark.sql_calls.index(kpi_sql)
    assert delete_at < insert_at


def test_main_rerun_same_batch_does_not_duplicate_append_tables(capsys):
    bad = adverse_payload(safety_id="TEST-BAD")
    bad["patient"]["drug"] = [{"drugcharacterization": "1"}]
    spark = _FakeSpark(text_lines={
        "adverse_events": [_pydantic_line(AdverseEventRaw, adverse_payload()),
                           _pydantic_line(AdverseEventRaw, bad)],
        "drug_recalls": [_pydantic_line(EnforcementRaw, recall_payload())],
        "hospitals": [_pydantic_line(HospitalRaw, hospital_payload())],
    })
    with _fake_spark_env(spark):
        assert databricks_main.main(_main_argv("b-rerun")) == 0
        assert databricks_main.main(_main_argv("b-rerun")) == 0
    assert '"status": "success"' in capsys.readouterr().out

    # Silver is overwritten and Bronze hash-deduped; append tables must be
    # cleared per batch_id first, so nothing doubles on the second run.
    assert len(_table_rows(spark, f"{CATALOG}.silver.silver_adverse_events")) == 1
    quarantine = _table_rows(spark, f"{CATALOG}.silver.silver_quarantine")
    assert [r["natural_key"] for r in quarantine] == ["TEST-BAD"]
    assert all(r["batch_id"] == "b-rerun" for r in quarantine)
    dq = _table_rows(spark, f"{CATALOG}.ops.ops_dq_results")
    assert {(r["source"], r["batch_id"]) for r in dq} == {
        ("adverse_events", "b-rerun"), ("drug_recalls", "b-rerun"),
        ("hospitals", "b-rerun")}
    deletes = [s for s in spark.sql_calls
               if "DELETE FROM" in s and "gold_exec_kpis" in s]
    inserts = [s for s in spark.sql_calls
               if "INSERT INTO" in s and "gold_exec_kpis" in s]
    assert len(deletes) == len(inserts) == 2


@pytest.mark.parametrize("schema", [ADVERSE_EVENT_SCHEMA_DDL,
                                    DRUG_RECALL_SCHEMA_DDL, HOSPITAL_SCHEMA_DDL])
def test_schema_ddl_is_single_struct(schema):
    assert schema.startswith("struct<") and schema.endswith(">")


def test_no_to_json_on_raw_payload_remains_in_sources():
    """Static regression guard for the original serverless failure.

    ``to_json(F.col("_raw_payload"))`` is legitimate only behind the
    ``_is_string_column`` guard in ``ensure_raw_payload`` -- the behavioural
    fake-Spark tests above (whose ``to_json`` raises on STRINGs) are the
    real proof; here we just pin the entrypoint/silver shapes.
    """
    root = Path(__file__).resolve().parents[1] / "src" / "transformations"
    bronze_src = (root / "bronze.py").read_text(encoding="utf-8")
    assert "to_json(_raw_payload)" not in bronze_src
    assert "_is_string_column" in bronze_src
    main_src = (root / "databricks_main.py").read_text(encoding="utf-8")
    assert "spark.read.text(path)" in main_src
    assert "spark.read.json" not in main_src
    silver_src = (root / "silver.py").read_text(encoding="utf-8")
    assert "from_json" in silver_src
