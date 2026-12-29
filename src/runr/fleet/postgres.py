"""Small synchronous adapter for PostgreSQL's system client library on Linux."""

from contextlib import contextmanager
from ctypes import CDLL, POINTER, c_char_p, c_int, c_void_p
from functools import cache

from runr.fleet.models import PermanentError

Strings = POINTER(c_char_p)


@cache
def _libpq():
    try:
        lib = CDLL("libpq.so.5")
    except OSError:
        raise PermanentError(
            "PostgreSQL storage requires the system libpq client library"
        ) from None

    def bind(fn, result, *args):
        fn.restype = result
        fn.argtypes = args

    bind(lib.PQconnectdbParams, c_void_p, Strings, Strings, c_int)
    bind(lib.PQstatus, c_int, c_void_p)
    bind(lib.PQfinish, None, c_void_p)
    bind(
        lib.PQexecParams,
        c_void_p,
        c_void_p,
        c_char_p,
        c_int,
        c_void_p,
        Strings,
        c_void_p,
        c_void_p,
        c_int,
    )
    bind(lib.PQresultStatus, c_int, c_void_p)
    bind(lib.PQresultErrorField, c_char_p, c_void_p, c_int)
    bind(lib.PQcmdTuples, c_char_p, c_void_p)
    bind(lib.PQntuples, c_int, c_void_p)
    bind(lib.PQnfields, c_int, c_void_p)
    bind(lib.PQgetvalue, c_char_p, c_void_p, c_int, c_int)
    bind(lib.PQgetisnull, c_int, c_void_p, c_int, c_int)
    bind(lib.PQclear, None, c_void_p)
    return lib


class Connection:
    def __init__(self, dsn):
        self.lib = _libpq()
        keys = (c_char_p * 4)(b"dbname", b"connect_timeout", b"client_encoding", None)
        values = (c_char_p * 4)(dsn.encode(), b"10", b"UTF8", None)
        self.handle = self.lib.PQconnectdbParams(keys, values, 1)
        try:
            if not self.handle or self.lib.PQstatus(self.handle) != 0:
                raise PermanentError(
                    "Could not connect to the fleet PostgreSQL database"
                )
            self._command("BEGIN")
            self._command("SET LOCAL client_min_messages = warning")
        except BaseException:
            self.close()
            raise

    @contextmanager
    def cursor(self):
        yield Cursor(self)

    def _command(self, sql):
        with self.cursor() as cur:
            cur.execute(sql)

    def commit(self):
        self._command("COMMIT")

    def rollback(self):
        self._command("ROLLBACK")

    def close(self):
        if self.handle:
            self.lib.PQfinish(self.handle)
            self.handle = None


class Cursor:
    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, params=()):
        # Only translate placeholders. libpq sends each value separately.
        first, *parts = sql.split("%s")
        if len(parts) != len(params):
            raise ValueError("Incorrect PostgreSQL parameter count")
        query = first + "".join(f"${i}{part}" for i, part in enumerate(parts, 1))
        encoded = [None if value is None else str(value).encode() for value in params]
        if any(value and b"\0" in value for value in encoded):
            raise ValueError("PostgreSQL text values cannot contain NUL")
        values = (c_char_p * len(params))(*encoded)
        lib = self.conn.lib
        result = lib.PQexecParams(
            self.conn.handle, query.encode(), len(params), None, values, None, None, 0
        )
        if not result:
            raise PermanentError("PostgreSQL connection failed")
        try:
            if lib.PQresultStatus(result) not in (
                1,
                2,
            ):  # PGRES_COMMAND_OK, PGRES_TUPLES_OK
                # SQLSTATE is safe to report. Server messages may contain secrets.
                code = lib.PQresultErrorField(result, ord("C")) or b"unknown"
                raise PermanentError(f"PostgreSQL fleet query failed ({code.decode()})")
            self.rowcount = int(lib.PQcmdTuples(result) or 0)
            columns = range(lib.PQnfields(result))
            self.rows = iter(
                [
                    tuple(
                        None
                        if lib.PQgetisnull(result, i, j)
                        else lib.PQgetvalue(result, i, j).decode()
                        for j in columns
                    )
                    for i in range(lib.PQntuples(result))
                ]
            )
        finally:
            lib.PQclear(result)

    def fetchone(self):
        return next(self.rows, None)

    def fetchall(self):
        return list(self.rows)
