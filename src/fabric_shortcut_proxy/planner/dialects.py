"""
SQL dialect adapters for split-query generation (F6).

Each dialect knows how to:
  - quote identifiers (table / column names)
  - render an integer CAST for the modulo split predicate
  - apply a row limit (LIMIT suffix vs. SQL Server's TOP prefix)

The right dialect is selected from the SQLAlchemy DB URL scheme, so the same
planner code produces correct SQL for SQLite, PostgreSQL and SQL Server.
"""
from __future__ import annotations

from datetime import date, datetime, timezone


class Dialect:
    """Generic ANSI-ish dialect (double-quoted identifiers, LIMIT suffix)."""

    name = "generic"
    int_cast_type = "INTEGER"
    quote_open = '"'
    quote_close = '"'

    def range_parameter(self, name: str, key_type: str | None) -> str:
        return f":{name}"

    def serialize_range_bound(self, value, key_type: str | None):
        return value

    def quote(self, ident: str) -> str:
        """Quote a single identifier, escaping any embedded quote char."""
        escaped = ident.replace(self.quote_close, self.quote_close * 2)
        return f"{self.quote_open}{escaped}{self.quote_close}"

    def quote_qualified(self, name: str) -> str:
        """Quote a possibly dotted identifier (e.g. ``schema.table``)."""
        return ".".join(self.quote(part) for part in name.split("."))

    def cast_int(self, expr: str) -> str:
        return f"CAST({expr} AS {self.int_cast_type})"

    def _split_modulo(self, key: str, divisor: str) -> str:
        return f"({self.cast_int(key)} % {divisor})"

    def render_projection(self, column, param_prefix: str) -> tuple[str, str, dict]:
        """Render one source expression, its output reference, and bind values."""
        source = self.quote(column.source_name)
        output = self.quote(column.name)
        if column.transform:
            raise ValueError(
                f"Dialect {self.name!r} does not support column transform "
                f"{column.transform.kind!r}"
            )
        projected = source if column.source_name == column.name else f"{source} AS {output}"
        return projected, output, {}

    def build_select(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        num_splits_param: str,
        split_index_param: str,
        max_rows_param: str,
    ) -> str:
        remainder = self._split_modulo(pk, f":{num_splits_param}")
        predicate = f"{remainder} = :{split_index_param}"
        return (
            f"SELECT {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"ORDER BY {pk} "
            f"LIMIT :{max_rows_param}"
        )

    def build_select_range(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        key_lo_param: str,
        key_hi_param: str,
        max_rows_param: str,
        key_type: str | None = None,
    ) -> str:
        """Range predicate (Phase 4): only this split's contiguous key slice,
        served straight off the PK index instead of a full-table modulo scan."""
        predicate = f"{pk} >= :{key_lo_param} AND {pk} < :{key_hi_param}"
        return (
            f"SELECT {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"ORDER BY {pk} "
            f"LIMIT :{max_rows_param}"
        )

    def build_select_row_number(
        self,
        *,
        projected: str,
        outer_projected: str | None = None,
        source: str,
        order_by: str,
        num_splits_param: str,
        split_index_param: str,
        max_rows_param: str,
    ) -> str:
        """Fallback split strategy for non-integer keys.

        Uses ROW_NUMBER() over a stable sort key, then shards rows by
        ``(row_number - 1) % num_splits``. This keeps behavior deterministic for
        sortable non-PK keys (e.g. string/date) without integer casting.
        """
        rownum = self.quote("__row_num")
        inner = (
            f"SELECT {projected}, "
            f"ROW_NUMBER() OVER (ORDER BY {order_by}) AS {rownum} "
            f"FROM {source}"
        )
        predicate = f"(({rownum} - 1) % :{num_splits_param}) = :{split_index_param}"
        outer = outer_projected or projected
        return (
            f"SELECT {outer} "
            f"FROM ({inner}) AS q "
            f"WHERE {predicate} "
            f"ORDER BY {rownum} "
            f"LIMIT :{max_rows_param}"
        )


class SQLiteDialect(Dialect):
    name = "sqlite"


class BigQueryDialect(Dialect):
    """GoogleSQL quoting and integer modulo split predicates."""

    name = "bigquery"
    int_cast_type = "INT64"
    quote_open = "`"
    quote_close = "`"

    def quote(self, ident: str) -> str:
        return ".".join(
            f"`{part.replace('`', '``')}`" for part in ident.split(".")
        )

    def build_select(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        num_splits_param: str,
        split_index_param: str,
        max_rows_param: str,
    ) -> str:
        remainder = (
            f"MOD(MOD({self.cast_int(pk)}, :{num_splits_param}) "
            f"+ :{num_splits_param}, :{num_splits_param})"
        )
        predicate = (
            f"({remainder}) = :{split_index_param}"
        )
        return (
            f"SELECT {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"ORDER BY {pk} "
            f"LIMIT :{max_rows_param}"
        )

    def build_select_range(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        key_lo_param: str,
        key_hi_param: str,
        max_rows_param: str,
        key_type: str | None = None,
    ) -> str:
        predicate = f"{pk} >= :{key_lo_param} AND {pk} < :{key_hi_param}"
        return (
            f"SELECT {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"ORDER BY {pk} "
            f"LIMIT :{max_rows_param}"
        )


class PostgresDialect(Dialect):
    name = "postgresql"
    int_cast_type = "BIGINT"

    def render_projection(self, column, param_prefix: str) -> tuple[str, str, dict]:
        if not column.transform:
            return super().render_projection(column, param_prefix)

        source = self.quote(column.source_name)
        output = self.quote(column.name)
        transform = column.transform
        if transform.kind == "random_token":
            expression = (
                f"CASE WHEN {source} IS NULL THEN NULL "
                f"ELSE CAST(gen_random_uuid() AS text) END AS {output}"
            )
            return expression, output, {}

        if transform.kind == "deterministic_hash":
            from fabric_shortcut_proxy import config

            key_param = f"fsp_token_key_{param_prefix}"
            domain_param = f"fsp_token_domain_{param_prefix}"
            value = f"CAST({source} AS text)"
            if transform.normalization in {"trim", "trim_lower"}:
                value = f"BTRIM({value})"
            if transform.normalization == "trim_lower":
                value = f"LOWER({value})"
            expression = (
                f"CASE WHEN {source} IS NULL THEN NULL "
                "ELSE UPPER(ENCODE(DIGEST("
                f"CAST(:{key_param} AS text) || '|' || "
                f"CAST(:{domain_param} AS text) || '|' || {value}, "
                f"'sha256'), 'hex')) END AS {output}"
            )
            params = {
                key_param: config.resolve_tokenization_key(transform.key_ref),
                domain_param: transform.domain or column.name,
            }
            return expression, output, params

        return super().render_projection(column, param_prefix)


class MSSQLDialect(Dialect):
    """SQL Server / T-SQL: bracket-quoted identifiers, TOP prefix, no LIMIT."""

    name = "mssql"
    int_cast_type = "BIGINT"
    quote_open = "["
    quote_close = "]"

    def quote(self, ident: str) -> str:
        escaped = ident.replace("]", "]]")
        return f"[{escaped}]"

    def render_projection(self, column, param_prefix: str) -> tuple[str, str, dict]:
        if not column.transform:
            return super().render_projection(column, param_prefix)

        source = self.quote(column.source_name)
        output = self.quote(column.name)
        transform = column.transform
        if transform.kind == "random_token":
            expression = (
                f"CASE WHEN {source} IS NULL THEN NULL "
                f"ELSE CONVERT(varchar(36), NEWID()) END AS {output}"
            )
            return expression, output, {}

        if transform.kind == "deterministic_hash":
            from fabric_shortcut_proxy import config

            key_param = f"fsp_token_key_{param_prefix}"
            domain_param = f"fsp_token_domain_{param_prefix}"
            value = f"CONVERT(nvarchar(max), {source})"
            if transform.normalization in {"trim", "trim_lower"}:
                value = f"LTRIM(RTRIM({value}))"
            if transform.normalization == "trim_lower":
                value = f"LOWER({value})"
            expression = (
                f"CASE WHEN {source} IS NULL THEN NULL "
                "ELSE CONVERT(varchar(64), HASHBYTES('SHA2_256', "
                f"CONCAT(CONVERT(nvarchar(max), :{key_param}), N'|', "
                f"CONVERT(nvarchar(max), :{domain_param}), N'|', {value})), 2) "
                f"END AS {output}"
            )
            params = {
                key_param: config.resolve_tokenization_key(transform.key_ref),
                domain_param: transform.domain or column.name,
            }
            return expression, output, params

        return super().render_projection(column, param_prefix)

    def build_select(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        num_splits_param: str,
        split_index_param: str,
        max_rows_param: str,
    ) -> str:
        predicate = (
            f"({self.cast_int(pk)} % :{num_splits_param}) = :{split_index_param}"
        )
        # TOP must precede the column list; parameterised TOP needs parentheses.
        return (
            f"SELECT TOP (:{max_rows_param}) {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"ORDER BY {pk}"
        )

    def build_select_range(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        key_lo_param: str,
        key_hi_param: str,
        max_rows_param: str,
        key_type: str | None = None,
    ) -> str:
        # T-SQL has no LIMIT: the range slice must use the TOP prefix too.
        predicate = f"{pk} >= :{key_lo_param} AND {pk} < :{key_hi_param}"
        return (
            f"SELECT TOP (:{max_rows_param}) {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"ORDER BY {pk}"
        )

    def build_select_row_number(
        self,
        *,
        projected: str,
        outer_projected: str | None = None,
        source: str,
        order_by: str,
        num_splits_param: str,
        split_index_param: str,
        max_rows_param: str,
    ) -> str:
        rownum = self.quote("__row_num")
        inner = (
            f"SELECT {projected}, "
            f"ROW_NUMBER() OVER (ORDER BY {order_by}) AS {rownum} "
            f"FROM {source}"
        )
        predicate = f"((q.{rownum} - 1) % :{num_splits_param}) = :{split_index_param}"
        outer = outer_projected or projected
        return (
            f"SELECT TOP (:{max_rows_param}) {outer} "
            f"FROM ({inner}) AS q "
            f"WHERE {predicate} "
            f"ORDER BY q.{rownum}"
        )


class OracleDialect(Dialect):
    """Oracle SQL: quoted identifiers and FETCH FIRST row-limit syntax."""

    name = "oracle"
    int_cast_type = "NUMBER(19)"

    def quote(self, ident: str) -> str:
        if getattr(ident, "quote", None) is True:
            return super().quote(str(ident))
        if len(ident) >= 2 and ident.startswith('"') and ident.endswith('"'):
            return super().quote(ident[1:-1].replace('""', '"'))
        # Oracle normalizes unquoted names to uppercase in the catalog, while
        # SQLAlchemy reflects those names to lowercase for Python callers.
        # Explicitly quoted names retain their configured case above.
        normalized = ident.upper() if ident.islower() else ident
        return super().quote(normalized)

    def render_projection(self, column, param_prefix: str) -> tuple[str, str, dict]:
        source = self.quote(column.source_name)
        output = Dialect.quote(self, column.name)
        if not column.transform:
            projected = source if source == output else f"{source} AS {output}"
            return projected, output, {}

        transform = column.transform
        if transform.kind == "random_token":
            expression = (
                f"CASE WHEN {source} IS NULL THEN NULL "
                f"ELSE RAWTOHEX(SYS_GUID()) END AS {output}"
            )
            return expression, output, {}

        if transform.kind == "deterministic_hash":
            from fabric_shortcut_proxy import config

            key_param = f"fsp_token_key_{param_prefix}"
            domain_param = f"fsp_token_domain_{param_prefix}"
            value = f"CAST({source} AS VARCHAR2(4000))"
            if transform.normalization in {"trim", "trim_lower"}:
                value = f"TRIM({value})"
            if transform.normalization == "trim_lower":
                value = f"LOWER({value})"
            expression = (
                f"CASE WHEN {source} IS NULL THEN NULL "
                "ELSE RAWTOHEX(STANDARD_HASH("
                f"CAST(:{key_param} AS VARCHAR2(4000)) || '|' || "
                f"CAST(:{domain_param} AS VARCHAR2(4000)) || '|' || {value}, "
                f"'SHA256')) END AS {output}"
            )
            params = {
                key_param: config.resolve_tokenization_key(transform.key_ref),
                domain_param: transform.domain or column.name,
            }
            return expression, output, params

        projected = source if source == output else f"{source} AS {output}"
        return projected, output, {}

    def build_select(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        num_splits_param: str,
        split_index_param: str,
        max_rows_param: str,
    ) -> str:
        predicate = (
            f"(MOD({self.cast_int(pk)}, :{num_splits_param})) = :{split_index_param}"
        )
        return (
            f"SELECT {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"ORDER BY {pk} "
            f"FETCH FIRST :{max_rows_param} ROWS ONLY"
        )

    def build_select_range(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        key_lo_param: str,
        key_hi_param: str,
        max_rows_param: str,
        key_type: str | None = None,
    ) -> str:
        predicate = (
            f"{pk} >= {self.range_parameter(key_lo_param, key_type)} "
            f"AND {pk} < {self.range_parameter(key_hi_param, key_type)}"
        )
        return (
            f"SELECT {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"ORDER BY {pk} "
            f"FETCH FIRST :{max_rows_param} ROWS ONLY"
        )

    def range_parameter(self, name: str, key_type: str | None) -> str:
        if key_type == "date":
            return f"TO_DATE(:{name}, 'YYYY-MM-DD')"
        if key_type == "timestamp":
            return f"TO_TIMESTAMP(:{name}, 'YYYY-MM-DD HH24:MI:SS.FF6')"
        if key_type == "timestamptz":
            return (
                f"TO_TIMESTAMP_TZ(:{name}, "
                "'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM')"
            )
        return f":{name}"

    def serialize_range_bound(self, value, key_type: str | None):
        if key_type == "date":
            if isinstance(value, datetime):
                value = value.date()
            if isinstance(value, date):
                return value.isoformat()
        if key_type in {"timestamp", "timestamptz"} and isinstance(value, datetime):
            if key_type == "timestamptz":
                if value.tzinfo is None:
                    value = value.replace(tzinfo=timezone.utc)
                value = value.astimezone(timezone.utc)
                offset = value.strftime("%z")
                zone = f"{offset[:3]}:{offset[3:]}"
                return f"{value.strftime('%Y-%m-%d %H:%M:%S.%f')} {zone}"
            return value.strftime("%Y-%m-%d %H:%M:%S.%f")
        return value

    def build_select_row_number(
        self,
        *,
        projected: str,
        outer_projected: str | None = None,
        source: str,
        order_by: str,
        num_splits_param: str,
        split_index_param: str,
        max_rows_param: str,
    ) -> str:
        rownum = self.quote("__row_num")
        inner = (
            f"SELECT {projected}, "
            f"ROW_NUMBER() OVER (ORDER BY {order_by}) AS {rownum} "
            f"FROM {source}"
        )
        predicate = f"(MOD((q.{rownum} - 1), :{num_splits_param})) = :{split_index_param}"
        outer = outer_projected or projected
        return (
            f"SELECT {outer} "
            f"FROM ({inner}) q "
            f"WHERE {predicate} "
            f"ORDER BY q.{rownum} "
            f"FETCH FIRST :{max_rows_param} ROWS ONLY"
        )


class DatabricksDialect(Dialect):
    """Databricks SQL: Spark-style quoting and BIGINT casts."""

    name = "databricks"
    int_cast_type = "BIGINT"
    quote_open = "`"
    quote_close = "`"

    def _split_modulo(self, key: str, divisor: str) -> str:
        return f"pmod({self.cast_int(key)}, {divisor})"

    def render_projection(self, column, param_prefix: str) -> tuple[str, str, dict]:
        if not column.transform:
            return super().render_projection(column, param_prefix)

        source = self.quote(column.source_name)
        output = self.quote(column.name)
        transform = column.transform
        if transform.kind == "random_token":
            expression = (
                f"CASE WHEN {source} IS NULL THEN NULL "
                f"ELSE uuid() END AS {output}"
            )
            return expression, output, {}

        if transform.kind == "deterministic_hash":
            from fabric_shortcut_proxy import config

            key_param = f"fsp_token_key_{param_prefix}"
            domain_param = f"fsp_token_domain_{param_prefix}"
            value = f"CAST({source} AS STRING)"
            if transform.normalization in {"trim", "trim_lower"}:
                value = f"trim({value})"
            if transform.normalization == "trim_lower":
                value = f"lower({value})"
            expression = (
                f"CASE WHEN {source} IS NULL THEN NULL "
                "ELSE upper(sha2(concat("
                f"CAST(:{key_param} AS STRING), '|', "
                f"CAST(:{domain_param} AS STRING), '|', {value}), 256)) "
                f"END AS {output}"
            )
            params = {
                key_param: config.resolve_tokenization_key(transform.key_ref),
                domain_param: transform.domain or column.name,
            }
            return expression, output, params

        return super().render_projection(column, param_prefix)

    def build_select_range(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        key_lo_param: str,
        key_hi_param: str,
        max_rows_param: str,
        key_type: str | None = None,
    ) -> str:
        predicate = f"{pk} >= :{key_lo_param} AND {pk} < :{key_hi_param}"
        return (
            f"SELECT {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"ORDER BY {pk} "
            f"LIMIT :{max_rows_param}"
        )


class RedshiftDialect(Dialect):
    """Amazon Redshift: ANSI double quotes, BIGINT cast, ``%`` modulo, LIMIT.

    Subclasses the base ANSI dialect (not PostgresDialect) so pgcrypto/
    gen_random_uuid tokenization is not inherited; Redshift tokenization is a
    separate, capability-gated phase.
    """

    name = "redshift"
    int_cast_type = "BIGINT"


class TeradataDialect(Dialect):
    """Teradata: ANSI double quotes, BIGINT cast, ``MOD`` operator, QUALIFY cap.

    Teradata ``TOP`` / ``FETCH FIRST`` require literal counts, so the bounded row
    limit is expressed with ``QUALIFY ROW_NUMBER()`` to keep it parameterizable.
    The ``MOD`` operator and QUALIFY form await live confirmation (issue #9 gate).
    """

    name = "teradata"
    int_cast_type = "BIGINT"

    def build_select(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        num_splits_param: str,
        split_index_param: str,
        max_rows_param: str,
    ) -> str:
        predicate = (
            f"({self.cast_int(pk)} MOD :{num_splits_param}) = :{split_index_param}"
        )
        return (
            f"SELECT {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"QUALIFY ROW_NUMBER() OVER (ORDER BY {pk}) <= :{max_rows_param} "
            f"ORDER BY {pk}"
        )

    def build_select_range(
        self,
        *,
        projected: str,
        source: str,
        pk: str,
        key_lo_param: str,
        key_hi_param: str,
        max_rows_param: str,
        key_type: str | None = None,
    ) -> str:
        predicate = f"{pk} >= :{key_lo_param} AND {pk} < :{key_hi_param}"
        return (
            f"SELECT {projected} "
            f"FROM {source} "
            f"WHERE {predicate} "
            f"QUALIFY ROW_NUMBER() OVER (ORDER BY {pk}) <= :{max_rows_param} "
            f"ORDER BY {pk}"
        )

    def build_select_row_number(
        self,
        *,
        projected: str,
        outer_projected: str | None = None,
        source: str,
        order_by: str,
        num_splits_param: str,
        split_index_param: str,
        max_rows_param: str,
    ) -> str:
        rownum = self.quote("__row_num")
        inner = (
            f"SELECT {projected}, "
            f"ROW_NUMBER() OVER (ORDER BY {order_by}) AS {rownum} "
            f"FROM {source}"
        )
        predicate = f"((q.{rownum} - 1) MOD :{num_splits_param}) = :{split_index_param}"
        outer = outer_projected or projected
        return (
            f"SELECT {outer} "
            f"FROM ({inner}) AS q "
            f"WHERE {predicate} "
            f"QUALIFY ROW_NUMBER() OVER (ORDER BY q.{rownum}) <= :{max_rows_param} "
            f"ORDER BY q.{rownum}"
        )


class ImpalaDialect(Dialect):
    """Apache Impala: backtick (Hive-style) quoting, BIGINT cast, ``%``, LIMIT."""

    name = "impala"
    int_cast_type = "BIGINT"
    quote_open = "`"
    quote_close = "`"


_SQLITE = SQLiteDialect()
_BIGQUERY = BigQueryDialect()
_POSTGRES = PostgresDialect()
_MSSQL = MSSQLDialect()
_ORACLE = OracleDialect()
_DATABRICKS = DatabricksDialect()
_REDSHIFT = RedshiftDialect()
_TERADATA = TeradataDialect()
_IMPALA = ImpalaDialect()
_GENERIC = Dialect()


def get_dialect(db_url: str) -> Dialect:
    """Return the dialect adapter for a SQLAlchemy DB URL."""
    scheme = db_url.lower().split("://", 1)[0]
    if "bigquery" in scheme:
        return _BIGQUERY
    if "mssql" in scheme:
        return _MSSQL
    # Redshift before PostgreSQL: reuses Postgres query syntax but is distinct.
    if "redshift" in scheme:
        return _REDSHIFT
    if "postgres" in scheme:
        return _POSTGRES
    if "oracle" in scheme:
        return _ORACLE
    if "databricks" in scheme:
        return _DATABRICKS
    if "teradata" in scheme:
        return _TERADATA
    if "impala" in scheme:
        return _IMPALA
    if "sqlite" in scheme:
        return _SQLITE
    return _GENERIC
