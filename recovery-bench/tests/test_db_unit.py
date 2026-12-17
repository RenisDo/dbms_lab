import pymysql

from bench import db


class FakePg(Exception):
    def __init__(self, s):
        super().__init__(s)
        self.sqlstate = s


def test_retryable_pg():
    assert db.is_retryable(FakePg("40P01"))
    assert db.is_retryable(FakePg("40001"))
    assert not db.is_retryable(FakePg("23505"))


def test_retryable_mysql():
    assert db.is_retryable(pymysql.err.OperationalError(1213, "Deadlock"))
    assert not db.is_retryable(pymysql.err.IntegrityError(1062, "dup"))


def test_connection_errors():
    assert db.is_connection_error(pymysql.err.OperationalError(2013, "Lost connection"))
    assert db.is_connection_error(pymysql.err.InterfaceError(0, ""))
    assert db.is_connection_error(FakePg("57P01"))  # admin shutdown
    assert db.is_connection_error(FakePg("08006"))
    assert not db.is_connection_error(FakePg("23514"))
