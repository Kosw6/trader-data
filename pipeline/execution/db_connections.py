"""동일 DB 대상에 새 libpq 연결을 만든다. 비밀값은 메모리에만 두고 DSN 로그에 남기지 않는다."""

import psycopg2


def independent_connection(db):
    parameters = dict(db.info.dsn_parameters)
    parameters["connect_timeout"] = 5
    if db.info.password:
        parameters["password"] = db.info.password
    return psycopg2.connect(**parameters)
