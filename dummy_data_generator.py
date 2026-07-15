#!/usr/bin/env python3
"""
Multi-Database Dummy Data Generator v2.0
Supports: MySQL, PostgreSQL, Oracle
Interactive CLI for schema inspection and dynamic data injection

Fixes in v2.0:
  1. Smart PK Detection (SERIAL vs manual PK)
  2. Password Masking (getpass)
  3. NOT NULL Constraint Handling (fallback values)
  4. UNIQUE Constraint Handling (track + prevent duplicates)
  5. Date/Timestamp Range Configuration (optional per column)
"""

import sys
import json
import uuid
from typing import Dict, List, Tuple, Any, Optional
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from abc import ABC, abstractmethod
import random
import string
from getpass import getpass
from faker import Faker

# Database drivers
try:
    import mysql.connector
    MYSQL_AVAILABLE = True
except ImportError:
    MYSQL_AVAILABLE = False

try:
    import psycopg2
    POSTGRES_AVAILABLE = True
except ImportError:
    POSTGRES_AVAILABLE = False

try:
    import cx_Oracle
    ORACLE_AVAILABLE = True
except ImportError:
    ORACLE_AVAILABLE = False


fake = Faker()


# ─────────────────────────────────────────────────────────────
# DATA CLASSES
# ─────────────────────────────────────────────────────────────

@dataclass
class ColumnInfo:
    """Column metadata"""
    name: str
    data_type: str
    nullable: bool
    is_pk: bool
    is_fk: bool
    fk_table: Optional[str] = None
    fk_column: Optional[str] = None
    fk_schema: Optional[str] = None
    is_unique: bool = False
    is_auto_increment: bool = False
    max_length: Optional[int] = None
    numeric_precision: Optional[int] = None
    numeric_scale: Optional[int] = None
    column_default: Optional[str] = None


@dataclass
class DateRangeConfig:
    """Date/Timestamp range configuration"""
    start_date: datetime = None
    end_date: datetime = None

    def __post_init__(self):
        if self.end_date is None:
            self.end_date = datetime.now()
        if self.start_date is None:
            self.start_date = self.end_date - timedelta(days=365)


# ─────────────────────────────────────────────────────────────
# ABSTRACT DATABASE CONNECTOR
# ─────────────────────────────────────────────────────────────

class DatabaseConnector(ABC):
    """Abstract base for DB connections"""

    def __init__(self, connection_params: Dict[str, Any]):
        self.connection_params = connection_params
        self.conn = None
        self.cursor = None

    @abstractmethod
    def connect(self) -> bool:
        pass

    @abstractmethod
    def get_columns(self, schema: str, table: str) -> List[ColumnInfo]:
        pass

    @abstractmethod
    def get_existing_fk_values(self, schema: str, table: str, column: str) -> List[Any]:
        pass

    @abstractmethod
    def batch_insert(self, schema: str, table: str, columns: List[str], rows: List[Tuple]) -> int:
        pass

    @abstractmethod
    def close(self):
        pass


# ─────────────────────────────────────────────────────────────
# MYSQL CONNECTOR
# ─────────────────────────────────────────────────────────────

class MySQLConnector(DatabaseConnector):
    """MySQL implementation"""

    def connect(self) -> bool:
        try:
            self.conn = mysql.connector.connect(
                host=self.connection_params.get('host', 'localhost'),
                port=self.connection_params.get('port', 3306),
                user=self.connection_params.get('user'),
                password=self.connection_params.get('password'),
                database=self.connection_params.get('database')
            )
            self.cursor = self.conn.cursor(dictionary=True)
            print("✓ MySQL connection successful")
            return True
        except Exception as e:
            print(f"✗ MySQL connection failed: {e}")
            return False

    def get_columns(self, schema: str, table: str) -> List[ColumnInfo]:
        """Query INFORMATION_SCHEMA with PK, FK, UNIQUE, AUTO_INCREMENT detection"""
        query = """
        SELECT
            c.COLUMN_NAME,
            c.DATA_TYPE,
            c.IS_NULLABLE,
            c.COLUMN_KEY,
            c.EXTRA,
            c.CHARACTER_MAXIMUM_LENGTH,
            c.NUMERIC_PRECISION,
            c.NUMERIC_SCALE,
            c.COLUMN_DEFAULT,
            kcu_fk.REFERENCED_TABLE_SCHEMA as FK_SCHEMA,
            kcu_fk.REFERENCED_TABLE_NAME as FK_TABLE,
            kcu_fk.REFERENCED_COLUMN_NAME as FK_COLUMN
        FROM INFORMATION_SCHEMA.COLUMNS c
        LEFT JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu_fk
            ON c.TABLE_SCHEMA = kcu_fk.TABLE_SCHEMA
            AND c.TABLE_NAME = kcu_fk.TABLE_NAME
            AND c.COLUMN_NAME = kcu_fk.COLUMN_NAME
            AND kcu_fk.REFERENCED_TABLE_NAME IS NOT NULL
        WHERE c.TABLE_SCHEMA = %s AND c.TABLE_NAME = %s
        ORDER BY c.ORDINAL_POSITION
        """
        self.cursor.execute(query, (schema, table))
        rows = self.cursor.fetchall()

        columns = []
        for row in rows:
            col = ColumnInfo(
                name=row['COLUMN_NAME'],
                data_type=row['DATA_TYPE'],
                nullable=row['IS_NULLABLE'] == 'YES',
                is_pk=row['COLUMN_KEY'] == 'PRI',
                is_fk=row['FK_TABLE'] is not None,
                fk_schema=row['FK_SCHEMA'],
                fk_table=row['FK_TABLE'],
                fk_column=row['FK_COLUMN'],
                is_unique=row['COLUMN_KEY'] == 'UNI',
                is_auto_increment='auto_increment' in (row['EXTRA'] or '').lower(),
                max_length=row['CHARACTER_MAXIMUM_LENGTH'],
                numeric_precision=row['NUMERIC_PRECISION'],
                numeric_scale=row['NUMERIC_SCALE'],
                column_default=row['COLUMN_DEFAULT']
            )
            columns.append(col)

        return columns

    def get_existing_fk_values(self, schema: str, table: str, column: str) -> List[Any]:
        query = f"SELECT DISTINCT `{column}` FROM `{schema}`.`{table}` LIMIT 1000"
        self.cursor.execute(query)
        return [row[column] for row in self.cursor.fetchall()]

    def batch_insert(self, schema: str, table: str, columns: List[str], rows: List[Tuple]) -> int:
        if not rows:
            return 0
        col_str = ', '.join([f'`{c}`' for c in columns])
        placeholders = ', '.join(['%s'] * len(columns))
        query = f"INSERT INTO `{schema}`.`{table}` ({col_str}) VALUES ({placeholders})"
        try:
            self.cursor.executemany(query, rows)
            self.conn.commit()
            return self.cursor.rowcount
        except Exception as e:
            self.conn.rollback()
            raise e

    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()


# ─────────────────────────────────────────────────────────────
# POSTGRESQL CONNECTOR
# ─────────────────────────────────────────────────────────────

class PostgreSQLConnector(DatabaseConnector):
    """PostgreSQL implementation"""

    def connect(self) -> bool:
        try:
            self.conn = psycopg2.connect(
                host=self.connection_params.get('host', 'localhost'),
                port=self.connection_params.get('port', 5432),
                user=self.connection_params.get('user'),
                password=self.connection_params.get('password'),
                database=self.connection_params.get('database')
            )
            self.conn.autocommit = False
            self.cursor = self.conn.cursor()
            print("✓ PostgreSQL connection successful")
            return True
        except Exception as e:
            print(f"✗ PostgreSQL connection failed: {e}")
            return False

    def get_columns(self, schema: str, table: str) -> List[ColumnInfo]:
        """Query pg_catalog + information_schema with PK, FK, UNIQUE, SERIAL detection"""

        # Main column query
        query = """
        SELECT
            c.column_name,
            c.data_type,
            c.is_nullable,
            c.character_maximum_length,
            c.numeric_precision,
            c.numeric_scale,
            c.column_default
        FROM information_schema.columns c
        WHERE c.table_schema = %s AND c.table_name = %s
        ORDER BY c.ordinal_position
        """
        self.cursor.execute(query, (schema, table))
        col_rows = self.cursor.fetchall()

        if not col_rows:
            return []

        # Get PK columns
        pk_query = """
        SELECT kcu.column_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
            ON tc.constraint_name = kcu.constraint_name
            AND tc.table_schema = kcu.table_schema
        WHERE tc.table_schema = %s AND tc.table_name = %s
            AND tc.constraint_type = 'PRIMARY KEY'
        """
        self.cursor.execute(pk_query, (schema, table))
        pk_columns = {row[0] for row in self.cursor.fetchall()}

        # Get UNIQUE columns
        uq_query = """
        SELECT kcu.column_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
            ON tc.constraint_name = kcu.constraint_name
            AND tc.table_schema = kcu.table_schema
        WHERE tc.table_schema = %s AND tc.table_name = %s
            AND tc.constraint_type = 'UNIQUE'
        """
        self.cursor.execute(uq_query, (schema, table))
        uq_columns = {row[0] for row in self.cursor.fetchall()}

        # Get FK columns
        fk_query = """
        SELECT
            kcu.column_name,
            ccu.table_schema as fk_schema,
            ccu.table_name as fk_table,
            ccu.column_name as fk_column
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
            ON tc.constraint_name = kcu.constraint_name
            AND tc.table_schema = kcu.table_schema
        JOIN information_schema.constraint_column_usage ccu
            ON tc.constraint_name = ccu.constraint_name
            AND tc.table_schema = ccu.table_schema
        WHERE tc.table_schema = %s AND tc.table_name = %s
            AND tc.constraint_type = 'FOREIGN KEY'
        """
        self.cursor.execute(fk_query, (schema, table))
        fk_map = {}
        for row in self.cursor.fetchall():
            fk_map[row[0]] = {'schema': row[1], 'table': row[2], 'column': row[3]}

        # Build column list
        columns = []
        for row in col_rows:
            col_name = row[0]
            col_default = row[6] or ''

            # Detect auto-increment: nextval('sequence') or SERIAL types
            is_auto = (
                'nextval(' in col_default.lower()
                or col_default.lower().startswith("nextval(")
            )

            fk_info = fk_map.get(col_name, {})

            col = ColumnInfo(
                name=col_name,
                data_type=row[1],
                nullable=row[2] == 'YES',
                is_pk=col_name in pk_columns,
                is_fk=col_name in fk_map,
                fk_schema=fk_info.get('schema'),
                fk_table=fk_info.get('table'),
                fk_column=fk_info.get('column'),
                is_unique=col_name in uq_columns,
                is_auto_increment=is_auto,
                max_length=row[3],
                numeric_precision=row[4],
                numeric_scale=row[5],
                column_default=row[6]
            )
            columns.append(col)

        return columns

    def get_existing_fk_values(self, schema: str, table: str, column: str) -> List[Any]:
        query = f'SELECT DISTINCT "{column}" FROM "{schema}"."{table}" LIMIT 1000'
        self.cursor.execute(query)
        return [row[0] for row in self.cursor.fetchall()]

    def batch_insert(self, schema: str, table: str, columns: List[str], rows: List[Tuple]) -> int:
        if not rows:
            return 0
        col_str = ', '.join([f'"{c}"' for c in columns])
        placeholders = ', '.join(['%s'] * len(columns))
        query = f'INSERT INTO "{schema}"."{table}" ({col_str}) VALUES ({placeholders})'
        try:
            for row in rows:
                self.cursor.execute(query, row)
            self.conn.commit()
            return len(rows)
        except Exception as e:
            self.conn.rollback()
            raise e

    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()


# ─────────────────────────────────────────────────────────────
# ORACLE CONNECTOR
# ─────────────────────────────────────────────────────────────

class OracleConnector(DatabaseConnector):
    """Oracle implementation"""

    def connect(self) -> bool:
        try:
            dsn = cx_Oracle.makedsn(
                self.connection_params.get('host', 'localhost'),
                self.connection_params.get('port', 1521),
                service_name=self.connection_params.get('service_name', 'xe')
            )
            self.conn = cx_Oracle.connect(
                user=self.connection_params.get('user'),
                password=self.connection_params.get('password'),
                dsn=dsn
            )
            self.cursor = self.conn.cursor()
            print("✓ Oracle connection successful")
            return True
        except Exception as e:
            print(f"✗ Oracle connection failed: {e}")
            return False

    def get_columns(self, schema: str, table: str) -> List[ColumnInfo]:
        """Query ALL_TAB_COLUMNS with PK, FK, UNIQUE, IDENTITY detection"""

        # Main columns
        col_query = """
        SELECT
            atc.COLUMN_NAME,
            atc.DATA_TYPE,
            atc.NULLABLE,
            atc.DATA_LENGTH,
            atc.DATA_PRECISION,
            atc.DATA_SCALE,
            atc.DATA_DEFAULT,
            atc.IDENTITY_COLUMN
        FROM ALL_TAB_COLUMNS atc
        WHERE UPPER(atc.OWNER) = UPPER(:schema)
            AND UPPER(atc.TABLE_NAME) = UPPER(:table)
        ORDER BY atc.COLUMN_ID
        """
        self.cursor.execute(col_query, {'schema': schema, 'table': table})
        col_rows = self.cursor.fetchall()

        if not col_rows:
            return []

        # PK columns
        pk_query = """
        SELECT acc.COLUMN_NAME
        FROM ALL_CONSTRAINTS ac
        JOIN ALL_CONS_COLUMNS acc
            ON ac.CONSTRAINT_NAME = acc.CONSTRAINT_NAME
            AND ac.OWNER = acc.OWNER
        WHERE UPPER(ac.OWNER) = UPPER(:schema)
            AND UPPER(ac.TABLE_NAME) = UPPER(:table)
            AND ac.CONSTRAINT_TYPE = 'P'
        """
        self.cursor.execute(pk_query, {'schema': schema, 'table': table})
        pk_columns = {row[0] for row in self.cursor.fetchall()}

        # UNIQUE columns
        uq_query = """
        SELECT acc.COLUMN_NAME
        FROM ALL_CONSTRAINTS ac
        JOIN ALL_CONS_COLUMNS acc
            ON ac.CONSTRAINT_NAME = acc.CONSTRAINT_NAME
            AND ac.OWNER = acc.OWNER
        WHERE UPPER(ac.OWNER) = UPPER(:schema)
            AND UPPER(ac.TABLE_NAME) = UPPER(:table)
            AND ac.CONSTRAINT_TYPE = 'U'
        """
        self.cursor.execute(uq_query, {'schema': schema, 'table': table})
        uq_columns = {row[0] for row in self.cursor.fetchall()}

        # FK columns
        fk_query = """
        SELECT
            acc.COLUMN_NAME,
            arc.OWNER as FK_SCHEMA,
            arc.TABLE_NAME as FK_TABLE,
            arcc.COLUMN_NAME as FK_COLUMN
        FROM ALL_CONSTRAINTS ac
        JOIN ALL_CONS_COLUMNS acc
            ON ac.CONSTRAINT_NAME = acc.CONSTRAINT_NAME AND ac.OWNER = acc.OWNER
        JOIN ALL_CONSTRAINTS arc
            ON ac.R_CONSTRAINT_NAME = arc.CONSTRAINT_NAME AND ac.R_OWNER = arc.OWNER
        JOIN ALL_CONS_COLUMNS arcc
            ON arc.CONSTRAINT_NAME = arcc.CONSTRAINT_NAME AND arc.OWNER = arcc.OWNER
        WHERE UPPER(ac.OWNER) = UPPER(:schema)
            AND UPPER(ac.TABLE_NAME) = UPPER(:table)
            AND ac.CONSTRAINT_TYPE = 'R'
        """
        self.cursor.execute(fk_query, {'schema': schema, 'table': table})
        fk_map = {}
        for row in self.cursor.fetchall():
            fk_map[row[0]] = {'schema': row[1], 'table': row[2], 'column': row[3]}

        columns = []
        for row in col_rows:
            col_name = row[0]
            col_default = (row[6] or '').strip()
            identity_col = (row[7] or 'NO').strip().upper()

            # Detect auto-increment: IDENTITY or sequence in default
            is_auto = (
                identity_col == 'YES'
                or '.nextval' in col_default.lower()
            )

            fk_info = fk_map.get(col_name, {})

            col = ColumnInfo(
                name=col_name,
                data_type=row[1],
                nullable=row[2] == 'Y',
                is_pk=col_name in pk_columns,
                is_fk=col_name in fk_map,
                fk_schema=fk_info.get('schema'),
                fk_table=fk_info.get('table'),
                fk_column=fk_info.get('column'),
                is_unique=col_name in uq_columns,
                is_auto_increment=is_auto,
                max_length=row[3],
                numeric_precision=row[4],
                numeric_scale=row[5],
                column_default=col_default if col_default else None
            )
            columns.append(col)

        return columns

    def get_existing_fk_values(self, schema: str, table: str, column: str) -> List[Any]:
        query = f'SELECT DISTINCT "{column}" FROM "{schema}"."{table}" WHERE ROWNUM <= 1000'
        self.cursor.execute(query)
        return [row[0] for row in self.cursor.fetchall()]

    def batch_insert(self, schema: str, table: str, columns: List[str], rows: List[Tuple]) -> int:
        if not rows:
            return 0
        col_str = ', '.join([f'"{c}"' for c in columns])
        placeholders = ', '.join([f':{i+1}' for i in range(len(columns))])
        query = f'INSERT INTO "{schema}"."{table}" ({col_str}) VALUES ({placeholders})'
        try:
            for row in rows:
                self.cursor.execute(query, row)
            self.conn.commit()
            return len(rows)
        except Exception as e:
            self.conn.rollback()
            raise e

    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()


# ─────────────────────────────────────────────────────────────
# DATA GENERATOR
# ─────────────────────────────────────────────────────────────

class DataGenerator:
    """Generate dummy data based on column type with constraint awareness"""

    def __init__(self, connector: DatabaseConnector):
        self.connector = connector
        self.fk_cache = {}
        self.unique_tracker = {}      # {column_name: set()} for UNIQUE columns
        self.date_ranges = {}         # {column_name: DateRangeConfig}
        self.pk_counter = {}          # {column_name: int} for manual PK

    def generate_value(self, column: ColumnInfo) -> Any:
        """Generate single value based on data type + constraints"""
        data_type = column.data_type.upper()

        # ── Auto-increment PK → skip (let DB handle) ──
        if column.is_auto_increment:
            return '__SKIP__'

        # ── Manual PK (not auto-increment) → generate sequential ID ──
        if column.is_pk and not column.is_auto_increment:
            if column.name not in self.pk_counter:
                self.pk_counter[column.name] = random.randint(100000, 200000)
            self.pk_counter[column.name] += 1
            return self.pk_counter[column.name]

        # ── FK reference → pick from existing parent values ──
        if column.is_fk and column.fk_table:
            cache_key = f"{column.fk_schema}.{column.fk_table}.{column.fk_column}"
            if cache_key not in self.fk_cache:
                fk_schema = column.fk_schema or ''
                self.fk_cache[cache_key] = self.connector.get_existing_fk_values(
                    fk_schema, column.fk_table, column.fk_column
                )
            if self.fk_cache[cache_key]:
                return random.choice(self.fk_cache[cache_key])
            elif not column.nullable:
                return self._fallback_value(column)
            else:
                return None

        # ── Generate by data type ──
        value = self._generate_by_type(column)

        # ── UNIQUE constraint check ──
        if column.is_unique:
            value = self._ensure_unique(column, value)

        # ── NOT NULL safety net ──
        if value is None and not column.nullable:
            value = self._fallback_value(column)

        return value

    def _generate_by_type(self, column: ColumnInfo) -> Any:
        """Generate value based on data type"""
        data_type = column.data_type.upper()
        col_name = column.name.lower()

        # ── NUMERIC types ──
        if any(t in data_type for t in ['INT', 'NUMBER', 'NUMERIC', 'DECIMAL']):
            precision = column.numeric_precision or 10
            scale = column.numeric_scale or 0
            if scale > 0:
                return round(random.uniform(1.0, 10 ** min(precision - scale, 6)), scale)
            else:
                max_val = min(10 ** min(precision, 9), 999999999)
                return random.randint(1, max_val)

        elif any(t in data_type for t in ['FLOAT', 'DOUBLE', 'REAL']):
            return round(random.uniform(10.0, 10000.0), 2)

        # ── STRING types ──
        elif any(t in data_type for t in ['VARCHAR', 'CHAR', 'STRING', 'VARYING', 'TEXT', 'CLOB']):
            max_len = column.max_length or 50
            max_len = min(max_len, 200)
            return self._generate_string_value(col_name, max_len)

        # ── DATE/TIMESTAMP types ──
        elif any(t in data_type for t in ['DATE', 'TIMESTAMP', 'TIME']):
            return self._generate_date_value(column)

        # ── BOOLEAN ──
        elif any(t in data_type for t in ['BOOLEAN', 'BOOL']):
            return random.choice([True, False])

        # ── BLOB/BINARY → skip ──
        elif any(t in data_type for t in ['BLOB', 'BINARY', 'RAW', 'BYTEA']):
            return None

        # ── Unknown type ──
        else:
            return None

    def _generate_string_value(self, col_name: str, max_len: int) -> str:
        """Smart string generation based on column name pattern"""
        if 'email' in col_name:
            return fake.email()[:max_len]
        elif 'phone' in col_name or 'noti' in col_name:
            return fake.numerify('08##########')[:max_len]
        elif 'name' in col_name:
            return fake.name()[:max_len]
        elif 'address' in col_name:
            return fake.address().replace('\n', ', ')[:max_len]
        elif 'code' in col_name:
            return fake.bothify('??###').upper()[:max_len]
        elif 'desc' in col_name:
            return fake.sentence(nb_words=6)[:max_len]
        elif 'curr' in col_name:
            return random.choice(['IDR', 'USD', 'SGD', 'EUR', 'MYR'])[:max_len]
        elif 'type' in col_name:
            return random.choice(['A', 'B', 'C', 'D'])[:max_len]
        elif 'status' in col_name or 'state' in col_name:
            return random.choice(['ACTIVE', 'INACTIVE', 'PENDING'])[:max_len]
        elif 'channel' in col_name:
            return random.choice(['WEB', 'MOBILE', 'ATM', 'USSD', 'API'])[:max_len]
        elif 'id' in col_name:
            return uuid.uuid4().hex[:max_len]
        else:
            return fake.word()[:max_len]

    def _generate_date_value(self, column: ColumnInfo) -> datetime:
        """Generate date/timestamp with optional custom range"""
        config = self.date_ranges.get(column.name)

        if config:
            start = config.start_date
            end = config.end_date
        else:
            # Default: last 365 days
            end = datetime.now()
            start = end - timedelta(days=365)

        delta = (end - start).total_seconds()
        random_seconds = random.uniform(0, max(delta, 1))
        return start + timedelta(seconds=random_seconds)

    def _ensure_unique(self, column: ColumnInfo, value: Any) -> Any:
        """Ensure UNIQUE constraint by tracking generated values"""
        if column.name not in self.unique_tracker:
            self.unique_tracker[column.name] = set()

        tracker = self.unique_tracker[column.name]
        data_type = column.data_type.upper()
        max_attempts = 100

        for attempt in range(max_attempts):
            if value not in tracker:
                tracker.add(value)
                return value

            # Re-generate with uniqueness
            if any(t in data_type for t in ['VARCHAR', 'CHAR', 'VARYING', 'TEXT']):
                max_len = column.max_length or 50
                value = f"{uuid.uuid4().hex[:min(max_len - 1, 31)]}"
            elif any(t in data_type for t in ['INT', 'NUMBER', 'NUMERIC']):
                value = random.randint(1, 999999999)
            else:
                value = f"{uuid.uuid4().hex[:12]}"

        # Last resort
        unique_val = f"{uuid.uuid4().hex}"
        tracker.add(unique_val)
        return unique_val

    def _fallback_value(self, column: ColumnInfo) -> Any:
        """Fallback value for NOT NULL columns when normal generation returns None"""
        data_type = column.data_type.upper()

        if any(t in data_type for t in ['INT', 'NUMBER', 'NUMERIC', 'DECIMAL', 'FLOAT', 'DOUBLE']):
            return 0
        elif any(t in data_type for t in ['VARCHAR', 'CHAR', 'VARYING', 'TEXT', 'CLOB', 'STRING']):
            return 'N/A'
        elif any(t in data_type for t in ['DATE', 'TIMESTAMP', 'TIME']):
            return datetime.now()
        elif any(t in data_type for t in ['BOOLEAN', 'BOOL']):
            return False
        else:
            return 'N/A'

    def generate_rows(self, columns: List[ColumnInfo], count: int) -> Tuple[List[Tuple], List[str]]:
        """Generate multiple rows, skip auto-increment columns"""
        rows = []

        # Determine which columns to include (skip auto-increment)
        included_cols = [c for c in columns if not c.is_auto_increment]

        print(f"\n  Generating {count} rows...")

        for i in range(count):
            row_values = []
            for col in included_cols:
                val = self.generate_value(col)
                if val == '__SKIP__':
                    continue
                row_values.append(val)
            rows.append(tuple(row_values))

            # Progress indicator
            if count >= 1000 and (i + 1) % (count // 10) == 0:
                pct = int((i + 1) / count * 100)
                print(f"  ... {pct}% ({i + 1}/{count})")

        col_names = [c.name for c in included_cols if not c.is_auto_increment]
        return rows, col_names


# ─────────────────────────────────────────────────────────────
# MAIN INTERACTIVE CLI
# ─────────────────────────────────────────────────────────────

class DummyDataGenerator:
    """Main interactive CLI"""

    def __init__(self):
        self.db_type = None
        self.connector = None
        self.schema = None
        self.table = None
        self.date_ranges = {}

    def select_db_type(self) -> str:
        """Step 1: Select database type"""
        print("\n" + "=" * 60)
        print("  DUMMY DATA GENERATOR v2.0 - Multi-Database Support")
        print("=" * 60)
        print("\n  Select Database Type:")
        print("  1. MySQL")
        print("  2. PostgreSQL")
        print("  3. Oracle")

        while True:
            choice = input("\n  Enter choice (1-3): ").strip()
            if choice == '1':
                return 'mysql'
            elif choice == '2':
                return 'postgresql'
            elif choice == '3':
                return 'oracle'
            else:
                print("  ✗ Invalid choice. Try again.")

    def input_connection_string(self, db_type: str) -> Dict[str, Any]:
        """Step 2: Input connection parameters with password masking"""
        print("\n" + "-" * 60)
        print("  Connection Parameters")
        print("-" * 60)

        params = {}

        if db_type == 'mysql':
            params['host'] = input("  Host (default: localhost): ").strip() or 'localhost'
            params['port'] = int(input("  Port (default: 3306): ").strip() or 3306)
            params['user'] = input("  User: ").strip()
            params['password'] = getpass("  Password: ")
            params['database'] = input("  Database: ").strip()

        elif db_type == 'postgresql':
            params['host'] = input("  Host (default: localhost): ").strip() or 'localhost'
            params['port'] = int(input("  Port (default: 5432): ").strip() or 5432)
            params['user'] = input("  User: ").strip()
            params['password'] = getpass("  Password: ")
            params['database'] = input("  Database: ").strip()

        elif db_type == 'oracle':
            params['host'] = input("  Host: ").strip()
            params['port'] = int(input("  Port (default: 1521): ").strip() or 1521)
            params['user'] = input("  User: ").strip()
            params['password'] = getpass("  Password: ")
            params['service_name'] = input("  Service Name (e.g., xe): ").strip()

        return params

    def select_table(self) -> Tuple[str, str]:
        """Step 4: Select schema and table (with input sanitization)"""
        print("\n" + "-" * 60)
        print("  Schema & Table Selection")
        print("-" * 60)

        schema = input("  Schema name: ").strip().rstrip(';')
        table = input("  Table name: ").strip().rstrip(';')

        return schema, table

    def inspect_table(self, schema: str, table: str) -> List[ColumnInfo]:
        """Step 5: Inspect table structure with enhanced display"""
        print("\n" + "-" * 60)
        print(f"  Inspecting {schema}.{table}")
        print("-" * 60)

        columns = self.connector.get_columns(schema, table)

        if not columns:
            print(f"  ✗ Table {schema}.{table} not found or has no columns")
            return None

        print(f"\n  ✓ Found {len(columns)} columns:\n")
        header = f"  {'Column Name':<20} {'Data Type':<25} {'Null':<6} {'PK':<4} {'UQ':<4} {'AI':<4} {'FK'}"
        print(header)
        print("  " + "-" * 90)

        for col in columns:
            nullable = "YES" if col.nullable else "NO"
            pk = "✓" if col.is_pk else ""
            uq = "✓" if col.is_unique else ""
            ai = "✓" if col.is_auto_increment else ""
            fk = f"→ {col.fk_table}.{col.fk_column}" if col.is_fk else ""
            print(f"  {col.name:<20} {col.data_type:<25} {nullable:<6} {pk:<4} {uq:<4} {ai:<4} {fk}")

        print(f"\n  Legend: PK=Primary Key, UQ=Unique, AI=Auto-Increment, FK=Foreign Key")

        return columns

    def configure_date_ranges(self, columns: List[ColumnInfo]) -> Dict[str, DateRangeConfig]:
        """Step 5b: Configure date/timestamp column ranges (optional)"""

        # Find date/timestamp columns
        date_columns = []
        for col in columns:
            dt = col.data_type.upper()
            if any(t in dt for t in ['DATE', 'TIMESTAMP', 'TIME']):
                # Skip auto-increment columns
                if not col.is_auto_increment:
                    date_columns.append(col)

        if not date_columns:
            return {}

        print("\n" + "-" * 60)
        print("  Date/Timestamp Column Configuration (optional)")
        print("-" * 60)
        print("\n  Found date/timestamp columns:\n")

        for i, col in enumerate(date_columns, 1):
            print(f"  [{i}] {col.name:<20} ({col.data_type})")

        print(f"\n  Default range: last 365 days for all columns")
        choice = input("\n  Configure custom range? (comma-separated numbers, or 'skip'): ").strip().lower()

        if choice == 'skip' or choice == '':
            print("  → Using default range (365 days) for all date columns")
            return {}

        # Parse selected columns
        date_ranges = {}
        try:
            selected_indices = [int(x.strip()) for x in choice.split(',')]
        except ValueError:
            print("  ✗ Invalid input. Using default range.")
            return {}

        for idx in selected_indices:
            if idx < 1 or idx > len(date_columns):
                print(f"  ✗ Invalid index: {idx}. Skipping.")
                continue

            col = date_columns[idx - 1]
            print(f"\n  Configure: {col.name} ({col.data_type})")
            print("  Range type:")
            print("  [1] Days ago (e.g., last 90 days)")
            print("  [2] Specific date range (YYYY-MM-DD to YYYY-MM-DD)")

            range_type = input("  Choose (1-2): ").strip()

            if range_type == '1':
                try:
                    days = int(input("  Enter days ago: ").strip())
                    end_date = datetime.now()
                    start_date = end_date - timedelta(days=days)
                    date_ranges[col.name] = DateRangeConfig(
                        start_date=start_date,
                        end_date=end_date
                    )
                    print(f"  ✓ {col.name}: {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')} ({days} days)")
                except ValueError:
                    print("  ✗ Invalid input. Using default.")

            elif range_type == '2':
                try:
                    start_str = input("  Start date (YYYY-MM-DD): ").strip()
                    end_str = input("  End date (YYYY-MM-DD): ").strip()
                    start_date = datetime.strptime(start_str, '%Y-%m-%d')
                    end_date = datetime.strptime(end_str, '%Y-%m-%d')

                    if start_date > end_date:
                        print("  ✗ Start date > end date. Swapping.")
                        start_date, end_date = end_date, start_date

                    date_ranges[col.name] = DateRangeConfig(
                        start_date=start_date,
                        end_date=end_date
                    )
                    print(f"  ✓ {col.name}: {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')}")
                except ValueError:
                    print("  ✗ Invalid date format. Using default.")
            else:
                print("  ✗ Invalid choice. Using default.")

        # Summary
        if date_ranges:
            print("\n  Date Range Summary:")
            print("  " + "-" * 50)
            for col_name, config in date_ranges.items():
                days_diff = (config.end_date - config.start_date).days
                print(f"  {col_name:<20} {config.start_date.strftime('%Y-%m-%d')} → {config.end_date.strftime('%Y-%m-%d')} ({days_diff} days)")

            unconfigured = [c.name for c in date_columns if c.name not in date_ranges]
            if unconfigured:
                print(f"  {'(others)':<20} Default (last 365 days)")

        return date_ranges

    def input_row_count(self) -> int:
        """Step 6: Input desired row count"""
        print("\n" + "-" * 60)
        print("  Generate Configuration")
        print("-" * 60)

        while True:
            try:
                count = int(input("  How many rows to generate? (1-100000): ").strip())
                if 1 <= count <= 100000:
                    return count
                else:
                    print("  ✗ Enter a number between 1 and 100000")
            except ValueError:
                print("  ✗ Invalid input. Enter a number.")

    def execute_injection(self, columns: List[ColumnInfo], count: int, date_ranges: Dict[str, DateRangeConfig]):
        """Step 7: Generate and inject data"""
        print("\n" + "-" * 60)
        print("  Data Generation & Injection")
        print("-" * 60)

        generator = DataGenerator(self.connector)
        generator.date_ranges = date_ranges

        rows, col_names = generator.generate_rows(columns, count)

        print(f"\n  ✓ Generated {len(rows)} rows")
        print(f"  ✓ Columns to insert ({len(col_names)}): {', '.join(col_names)}")

        # Show sample row
        if rows:
            print(f"\n  Sample row (first):")
            for i, col_name in enumerate(col_names):
                val = rows[0][i]
                val_str = str(val)[:50]
                print(f"    {col_name:<20} = {val_str}")

        confirm = input("\n  Proceed with injection? (yes/no): ").strip().lower()
        if confirm != 'yes':
            print("  ✗ Cancelled")
            return

        # Batch insert with chunking
        chunk_size = 5000
        total_inserted = 0

        try:
            for i in range(0, len(rows), chunk_size):
                chunk = rows[i:i + chunk_size]
                inserted = self.connector.batch_insert(self.schema, self.table, col_names, chunk)
                total_inserted += inserted
                if len(rows) > chunk_size:
                    print(f"  ... inserted {total_inserted}/{len(rows)} rows")

            print(f"\n  ✓ Successfully inserted {total_inserted} rows into {self.schema}.{self.table}")

            summary = {
                'database': self.db_type,
                'schema': self.schema,
                'table': self.table,
                'rows_inserted': total_inserted,
                'columns_used': len(col_names),
                'date_ranges_configured': len(date_ranges),
                'timestamp': datetime.now().isoformat()
            }
            print(f"\n{json.dumps(summary, indent=2)}")

        except Exception as e:
            print(f"\n  ✗ Injection failed: {e}")

    def run(self):
        """Main execution flow"""
        try:
            # Step 1: Select DB type
            self.db_type = self.select_db_type()

            # Step 2: Get connection params (with password masking)
            conn_params = self.input_connection_string(self.db_type)

            # Step 3: Create connector
            if self.db_type == 'mysql':
                if not MYSQL_AVAILABLE:
                    print("  ✗ mysql-connector-python not installed. Run: pip install mysql-connector-python")
                    return
                self.connector = MySQLConnector(conn_params)
            elif self.db_type == 'postgresql':
                if not POSTGRES_AVAILABLE:
                    print("  ✗ psycopg2 not installed. Run: pip install psycopg2-binary")
                    return
                self.connector = PostgreSQLConnector(conn_params)
            elif self.db_type == 'oracle':
                if not ORACLE_AVAILABLE:
                    print("  ✗ cx_Oracle not installed. Run: pip install cx_Oracle")
                    return
                self.connector = OracleConnector(conn_params)

            # Step 4: Validate connection
            if not self.connector.connect():
                return

            # Step 5: Select schema and table
            self.schema, self.table = self.select_table()

            # Step 6: Inspect table
            columns = self.inspect_table(self.schema, self.table)
            if not columns:
                return

            # Step 5b: Configure date/timestamp ranges (optional)
            date_ranges = self.configure_date_ranges(columns)

            # Step 7: Input row count
            row_count = self.input_row_count()

            # Step 8: Generate and inject
            self.execute_injection(columns, row_count, date_ranges)

        except KeyboardInterrupt:
            print("\n\n  ✗ Cancelled by user")
        except Exception as e:
            print(f"\n  ✗ Error: {e}")
            import traceback
            traceback.print_exc()
        finally:
            if self.connector:
                self.connector.close()
                print("\n  ✓ Connection closed")


if __name__ == '__main__':
    generator = DummyDataGenerator()
    generator.run()
