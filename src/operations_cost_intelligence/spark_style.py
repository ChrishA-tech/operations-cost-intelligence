"""A small lazy DataFrame-style API in pure Python, PySpark-style only.

This is NOT Apache Spark and NOT PySpark. There is no JVM, no cluster,
no distributed execution and no Spark dependency. It borrows the shape
of the PySpark DataFrame API - select, filter, withColumn, groupBy,
agg, orderBy, and actions such as collect and count - so transformation
logic written here reads like Spark code and the semantics below are
explicit and testable on one machine with the standard library only.

Semantics (Spark-like, with honest differences labelled):

- Lazy: transformations build a plan and run nothing. Only an action
  (collect, count, show) executes, and a callable source is not called
  before then. Column validation is also deferred to action time; real
  Spark analyses some plans earlier. That is a stated difference.
- Nulls: arithmetic and comparisons involving None produce None.
  filter keeps only rows where the condition is exactly True.
- Aggregates: avg, sum, min and max ignore None and return None when a
  group has no non-null value. count("*") counts rows, count(column)
  counts non-null values. A global agg on empty input still returns
  one row, as Spark does.
- groupBy: None is its own group key. Output order is first-seen key
  order, which is deterministic here; Spark groupBy output is
  unordered, so always orderBy before relying on order.
- orderBy: ascending puts nulls first and descending puts nulls last,
  matching Spark defaults. Sorting is stable.
- Division by zero returns None rather than raising, matching Spark
  with ANSI mode off.
- Unknown columns, duplicate output names, aggregates in select and
  incomparable comparison types raise AnalysisError at action time.
"""

import builtins

from .errors import AnalysisError

__all__ = [
    "DataFrame", "GroupedData", "Column", "col", "lit", "when",
    "avg", "sum", "count", "min", "max", "abs", "round",
]


class Column:
    """An expression tree node. Build with col(), lit() and operators."""

    __hash__ = object.__hash__

    def __init__(self, kind, args=(), name=None):
        self.kind = kind
        self.args = args
        self.name = name  # alias, when set

    # -- naming and sorting -------------------------------------------------
    def alias(self, name):
        if not isinstance(name, str) or not name:
            raise AnalysisError("alias must be a non-empty string")
        return Column(self.kind, self.args, name=name)

    def asc(self):
        return _SortKey(self, ascending=True)

    def desc(self):
        return _SortKey(self, ascending=False)

    # -- predicates ---------------------------------------------------------
    def isNull(self):
        return Column("is_null", (self,))

    def isNotNull(self):
        return Column("is_not_null", (self,))

    def isin(self, *values):
        return Column("isin", (self, tuple(values)))

    # -- operators ----------------------------------------------------------
    def _binary(self, kind, other):
        return Column(kind, (self, _as_column(other)))

    def __eq__(self, other):
        return self._binary("eq", other)

    def __ne__(self, other):
        return self._binary("ne", other)

    def __lt__(self, other):
        return self._binary("lt", other)

    def __le__(self, other):
        return self._binary("le", other)

    def __gt__(self, other):
        return self._binary("gt", other)

    def __ge__(self, other):
        return self._binary("ge", other)

    def __add__(self, other):
        return self._binary("add", other)

    def __radd__(self, other):
        return _as_column(other)._binary("add", self)

    def __sub__(self, other):
        return self._binary("sub", other)

    def __rsub__(self, other):
        return _as_column(other)._binary("sub", self)

    def __mul__(self, other):
        return self._binary("mul", other)

    def __rmul__(self, other):
        return _as_column(other)._binary("mul", self)

    def __truediv__(self, other):
        return self._binary("div", other)

    def __rtruediv__(self, other):
        return _as_column(other)._binary("div", self)

    def __and__(self, other):
        return self._binary("and", other)

    def __or__(self, other):
        return self._binary("or", other)

    def __invert__(self):
        return Column("not", (self,))

    def __repr__(self):
        return f"Column({self._label()})"

    def _label(self):
        if self.name:
            return self.name
        if self.kind == "col":
            return self.args[0]
        if self.kind == "lit":
            return repr(self.args[0])
        if self.kind == "agg":
            func, inner = self.args
            return f"{func}({inner._label() if inner is not None else '*'})"
        return self.kind


class _SortKey:
    def __init__(self, column, ascending):
        self.column = column
        self.ascending = ascending


class _When:
    """when(condition, value).otherwise(value), as in Spark functions."""

    def __init__(self, branches):
        self.branches = branches  # list of (condition Column, value Column)

    def when(self, condition, value):
        return _When(self.branches + [(condition, _as_column(value))])

    def otherwise(self, value):
        return Column("case", (tuple(self.branches), _as_column(value)))


def col(name):
    if not isinstance(name, str) or not name:
        raise AnalysisError("col() needs a non-empty column name")
    return Column("col", (name,))


def lit(value):
    return Column("lit", (value,))


def when(condition, value):
    if not isinstance(condition, Column):
        raise AnalysisError("when() condition must be a Column expression")
    return _When([(condition, _as_column(value))])


def _as_column(value):
    return value if isinstance(value, Column) else lit(value)


def _agg(func, column):
    if column == "*":
        if func != "count":
            raise AnalysisError(f"{func}('*') is not supported; only count('*')")
        return Column("agg", (func, None))
    return Column("agg", (func, col(column) if isinstance(column, str) else column))


def avg(column):
    return _agg("avg", column)


def sum(column):  # noqa: A001 - Spark function name, deliberate
    return _agg("sum", column)


def count(column="*"):
    return _agg("count", column)


def min(column):  # noqa: A001 - Spark function name, deliberate
    return _agg("min", column)


def max(column):  # noqa: A001 - Spark function name, deliberate
    return _agg("max", column)


def abs(column):  # noqa: A001 - Spark function name, deliberate
    return Column("abs", (_as_column(column) if not isinstance(column, str)
                           else col(column),))


def round(column, scale=0):  # noqa: A001 - Spark function name, deliberate
    inner = col(column) if isinstance(column, str) else _as_column(column)
    return Column("round", (inner, scale))


# ---------------------------------------------------------------------------
# Expression evaluation
# ---------------------------------------------------------------------------

def _available(row):
    return ", ".join(sorted(row)) or "(no columns)"


def _eval(expr, row):
    kind = expr.kind
    if kind == "col":
        name = expr.args[0]
        if name not in row:
            raise AnalysisError(
                f"unknown column {name!r}; available: {_available(row)}")
        return row[name]
    if kind == "lit":
        return expr.args[0]
    if kind == "agg":
        raise AnalysisError("aggregate expression used outside agg()")
    if kind == "is_null":
        return _eval(expr.args[0], row) is None
    if kind == "is_not_null":
        return _eval(expr.args[0], row) is not None
    if kind == "isin":
        value = _eval(expr.args[0], row)
        return None if value is None else value in expr.args[1]
    if kind == "not":
        value = _eval(expr.args[0], row)
        return None if value is None else not value
    if kind == "abs":
        value = _eval(expr.args[0], row)
        return None if value is None else builtins.abs(value)
    if kind == "round":
        value = _eval(expr.args[0], row)
        return None if value is None else builtins.round(value, expr.args[1])
    if kind == "case":
        branches, otherwise = expr.args
        for condition, value in branches:
            if _eval(condition, row) is True:
                return _eval(value, row)
        return _eval(otherwise, row)
    # Binary operators: None propagates, as in Spark SQL.
    left = _eval(expr.args[0], row)
    right = _eval(expr.args[1], row)
    if kind in ("and", "or"):
        # Three-valued logic: False AND null is False, True OR null is True.
        if kind == "and" and (left is False or right is False):
            return False
        if kind == "or" and (left is True or right is True):
            return True
        if left is None or right is None:
            return None
        return bool(left and right) if kind == "and" else bool(left or right)
    if left is None or right is None:
        return None
    try:
        if kind == "eq":
            return left == right
        if kind == "ne":
            return left != right
        if kind == "lt":
            return left < right
        if kind == "le":
            return left <= right
        if kind == "gt":
            return left > right
        if kind == "ge":
            return left >= right
        if kind == "add":
            return left + right
        if kind == "sub":
            return left - right
        if kind == "mul":
            return left * right
        if kind == "div":
            return None if right == 0 else left / right
    except TypeError as exc:
        raise AnalysisError(
            f"cannot apply {kind} to {left!r} and {right!r}") from exc
    raise AnalysisError(f"unknown expression kind {kind!r}")


def _output_name(expr):
    if expr.name:
        return expr.name
    if expr.kind == "col":
        return expr.args[0]
    return expr._label()


def _check_unique(names, where):
    seen, dupes = set(), []
    for name in names:
        if name in seen and name not in dupes:
            dupes.append(name)
        seen.add(name)
    if dupes:
        raise AnalysisError(f"duplicate output column(s) in {where}: {dupes}")


# ---------------------------------------------------------------------------
# DataFrame
# ---------------------------------------------------------------------------

class DataFrame:
    """Lazy plan over a list of row dicts, or a callable returning them."""

    def __init__(self, plan, explain_steps, columns=None):
        self._plan = plan                # callable -> list[dict]
        self._explain_steps = explain_steps
        self._columns = columns          # known output names, or None

    @classmethod
    def from_rows(cls, rows):
        """rows: list of dicts, or a zero-argument callable returning one.

        A callable is the lazy source: it runs only at action time, which
        is how a live fetch can sit behind a plan without executing early.
        """
        if callable(rows):
            def plan():
                data = rows()
                return _validate_rows(data)
            return cls(plan, ["Source(callable, lazy)"])
        snapshot = _validate_rows(rows)
        columns = list(snapshot[0]) if snapshot else None
        return cls(lambda: [dict(r) for r in snapshot],
                   [f"Source(rows={len(snapshot)})"], columns)

    @property
    def columns(self):
        """Output column names when known without executing, else None."""
        return list(self._columns) if self._columns is not None else None

    def explain(self):
        """The lazy plan, most recent transformation first, Spark-style."""
        return "\n".join(reversed(self._explain_steps))

    def _derive(self, step, transform, columns=None):
        parent = self
        return DataFrame(lambda: transform(parent._plan()),
                         self._explain_steps + [step], columns)

    # -- transformations (lazy) ---------------------------------------------
    def select(self, *columns):
        if not columns:
            raise AnalysisError("select() needs at least one column")
        exprs = [col(c) if isinstance(c, str) else c for c in columns]
        for expr in exprs:
            if not isinstance(expr, Column):
                raise AnalysisError(f"select() got a non-Column: {expr!r}")
        names = [_output_name(e) for e in exprs]

        def transform(rows):
            _check_unique(names, "select")
            for expr in exprs:
                if expr.kind == "agg":
                    raise AnalysisError(
                        "aggregate in select(); use groupBy().agg() or agg()")
            return [{name: _eval(expr, row) for name, expr in zip(names, exprs)}
                    for row in rows]
        return self._derive(f"Project({', '.join(names)})", transform, names)

    def filter(self, condition):
        if not isinstance(condition, Column):
            raise AnalysisError("filter() needs a Column condition, "
                                "for example col('x') > 1")
        return self._derive(
            "Filter(condition)",
            lambda rows: [r for r in rows if _eval(condition, r) is True],
            self._columns)

    where = filter

    def withColumn(self, name, expr):
        if not isinstance(name, str) or not name:
            raise AnalysisError("withColumn() needs a non-empty name")
        expr = _as_column(expr)
        columns = None
        if self._columns is not None:
            columns = self._columns if name in self._columns \
                else self._columns + [name]
        return self._derive(
            f"WithColumn({name})",
            lambda rows: [{**r, name: _eval(expr, r)} for r in rows],
            columns)

    def drop(self, *names):
        return self._derive(
            f"Drop({', '.join(names)})",
            lambda rows: [{k: v for k, v in r.items() if k not in names}
                          for r in rows],
            [c for c in self._columns if c not in names]
            if self._columns is not None else None)

    def distinct(self):
        def transform(rows):
            seen, out = set(), []
            for row in rows:
                key = tuple(sorted(row.items()))
                if key not in seen:
                    seen.add(key)
                    out.append(row)
            return out
        return self._derive("Distinct", transform, self._columns)

    def limit(self, n):
        if not isinstance(n, int) or n < 0:
            raise AnalysisError("limit() needs a non-negative integer")
        return self._derive(f"Limit({n})", lambda rows: rows[:n],
                            self._columns)

    def orderBy(self, *keys, ascending=True):
        if not keys:
            raise AnalysisError("orderBy() needs at least one key")
        if isinstance(ascending, (list, tuple)):
            if len(ascending) != len(keys):
                raise AnalysisError(
                    "ascending list must match the number of orderBy keys")
            directions = list(ascending)
        else:
            directions = [ascending] * len(keys)
        sort_keys = []
        for key, asc in zip(keys, directions):
            if isinstance(key, _SortKey):
                sort_keys.append(key)
            elif isinstance(key, str):
                sort_keys.append(_SortKey(col(key), asc))
            elif isinstance(key, Column):
                sort_keys.append(_SortKey(key, asc))
            else:
                raise AnalysisError(f"orderBy() got a non-Column key: {key!r}")
        labels = ", ".join(
            f"{k.column._label()} {'ASC' if k.ascending else 'DESC'}"
            for k in sort_keys)

        def transform(rows):
            out = list(rows)
            # Stable sort, last key first, so earlier keys dominate.
            for key in reversed(sort_keys):
                values = [_eval(key.column, r) for r in out]
                paired = list(zip(values, out))
                non_null = [(v, r) for v, r in paired if v is not None]
                nulls = [r for v, r in paired if v is None]
                try:
                    non_null.sort(key=lambda pair: pair[0],
                                  reverse=not key.ascending)
                except TypeError as exc:
                    raise AnalysisError(
                        f"cannot order by {key.column._label()!r}: "
                        "mixed incomparable types") from exc
                ordered = [r for _, r in non_null]
                # Spark defaults: ASC nulls first, DESC nulls last.
                out = nulls + ordered if key.ascending else ordered + nulls
            return out
        return self._derive(f"Sort({labels})", transform, self._columns)

    def groupBy(self, *keys):
        if not keys:
            raise AnalysisError("groupBy() needs at least one key; "
                                "use agg() for a global aggregation")
        exprs = [col(k) if isinstance(k, str) else k for k in keys]
        for expr in exprs:
            if not isinstance(expr, Column) or expr.kind == "agg":
                raise AnalysisError(f"groupBy() got an invalid key: {expr!r}")
        return GroupedData(self, exprs)

    def agg(self, *exprs):
        """Global aggregation: one output row, even on empty input."""
        return GroupedData(self, []).agg(*exprs)

    # -- actions (execute the plan) -----------------------------------------
    def collect(self):
        return self._plan()

    def count(self):
        return len(self._plan())

    def show(self, n=20):
        rows = self._plan()
        shown = rows[:n]
        columns = list(shown[0]) if shown else (self._columns or [])
        widths = {c: builtins.max([len(c)] +
                                  [len(_format(r.get(c))) for r in shown])
                  for c in columns}
        border = "+" + "+".join("-" * (widths[c] + 2) for c in columns) + "+"
        lines = [border,
                 "|" + "|".join(f" {c:<{widths[c]}} " for c in columns) + "|",
                 border]
        for row in shown:
            lines.append("|" + "|".join(
                f" {_format(row.get(c)):<{widths[c]}} " for c in columns) + "|")
        lines.append(border)
        if len(rows) > n:
            lines.append(f"only showing top {n} rows")
        print("\n".join(lines))


def _format(value):
    return "null" if value is None else str(value)


def _validate_rows(rows):
    if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
        raise AnalysisError("source must be a list of row dicts")
    return [dict(r) for r in rows]


class GroupedData:
    """Returned by groupBy(); agg() completes the transformation."""

    def __init__(self, dataframe, key_exprs):
        self._df = dataframe
        self._key_exprs = key_exprs

    def agg(self, *exprs):
        if not exprs:
            raise AnalysisError("agg() needs at least one aggregate")
        for expr in exprs:
            if not isinstance(expr, Column) or expr.kind != "agg":
                raise AnalysisError(
                    f"agg() needs aggregate expressions such as avg('x'), "
                    f"got {expr!r}")
        key_names = [_output_name(e) for e in self._key_exprs]
        agg_names = [_output_name(e) for e in exprs]
        names = key_names + agg_names
        key_exprs = self._key_exprs

        def transform(rows):
            _check_unique(names, "agg")
            groups, order = {}, []
            if not key_exprs:
                groups[()] = list(rows)
                order = [()]
            else:
                for row in rows:
                    key = tuple(_eval(e, row) for e in key_exprs)
                    if key not in groups:
                        groups[key] = []
                        order.append(key)
                    groups[key].append(row)
            out = []
            for key in order:
                members = groups[key]
                result = dict(zip(key_names, key))
                for name, expr in zip(agg_names, exprs):
                    result[name] = _aggregate(expr, members)
                out.append(result)
            return out

        step = (f"Aggregate(keys=[{', '.join(key_names)}], "
                f"aggs=[{', '.join(agg_names)}])")
        return self._df._derive(step, transform, names)


def _aggregate(expr, rows):
    func, inner = expr.args
    if inner is None:  # count("*")
        return len(rows)
    values = [v for v in (_eval(inner, r) for r in rows) if v is not None]
    if func == "count":
        return len(values)
    if not values:
        return None
    try:
        if func == "avg":
            return builtins.sum(values) / len(values)
        if func == "sum":
            return builtins.sum(values)
        if func == "min":
            return builtins.min(values)
        if func == "max":
            return builtins.max(values)
    except TypeError as exc:
        raise AnalysisError(f"cannot compute {func} over {values[:3]!r}...") \
            from exc
    raise AnalysisError(f"unknown aggregate {func!r}")
