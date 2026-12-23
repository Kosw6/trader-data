"""macro_series 조회·등록·수정·삭제 SQL을 담당한다.

호출자는 RealDictCursor를 전달한다.
트랜잭션의 commit과 rollback은 상위 함수에서 관리한다.
"""

from repositories.data_schema import data_table

COLUMNS = (
    "id, provider, external_series_id, name, category, "
    "frequency, unit, seasonal_adjustment, country_code"
)


def find_series(cursor, provider, series_id, *, lock=False):
    """제공자와 외부 시리즈 ID로 지표 한 건을 조회한다."""
    sql = f"""
        SELECT {COLUMNS}
        FROM {data_table('macro_series')}
        WHERE provider = %s
          AND external_series_id = %s
    """

    if lock:
        sql += " FOR UPDATE"

    cursor.execute(sql, (provider, series_id))
    row = cursor.fetchone()

    return dict(row) if row is not None else None


def insert_series(cursor, record):
    """검증이 끝난 지표 정보를 등록하고 저장된 행을 반환한다."""
    cursor.execute(
        f"""
        INSERT INTO {data_table('macro_series')} (
            provider,
            external_series_id,
            name,
            category,
            frequency,
            unit,
            seasonal_adjustment,
            country_code
        ) VALUES (
            %(provider)s,
            %(external_series_id)s,
            %(name)s,
            %(category)s,
            %(frequency)s,
            %(unit)s,
            %(seasonal_adjustment)s,
            %(country_code)s
        )
        RETURNING {COLUMNS}
        """,
        record,
    )

    return dict(cursor.fetchone())


def update_series_display(
    cursor,
    provider,
    series_id,
    name,
    category,
):
    """지표의 표시 이름과 분류를 수정한다."""
    cursor.execute(
        f"""
        UPDATE {data_table('macro_series')}
        SET name = %s,
            category = %s
        WHERE provider = %s
          AND external_series_id = %s
        RETURNING {COLUMNS}
        """,
        (name, category, provider, series_id),
    )

    row = cursor.fetchone()

    return dict(row) if row is not None else None


def delete_unused_series(cursor, provider, series_id):
    """관측값과 상태 이력이 없는 지표 정의만 삭제한다."""
    # 검사 중 다른 작업이 같은 지표를 변경하지 못하게 잠근다.
    row = find_series(
        cursor,
        provider,
        series_id,
        lock=True,
    )

    if row is None:
        return None

    cursor.execute(
        f"""
        SELECT EXISTS (
            SELECT 1
            FROM {data_table('macro_observation')}
            WHERE series_id = %s
        ) OR EXISTS (
            SELECT 1
            FROM {data_table('macro_observation_status')}
            WHERE series_id = %s
        ) AS in_use
        """,
        (row["id"], row["id"]),
    )

    if cursor.fetchone()["in_use"]:
        raise ValueError(
            "관측값 또는 상태 이력이 있는 지표는 삭제할 수 없습니다."
        )

    cursor.execute(
        f"DELETE FROM {data_table('macro_series')} WHERE id = %s",
        (row["id"],),
    )

    if cursor.rowcount != 1:
        raise RuntimeError("지표 삭제 결과를 확인하지 못했습니다.")

    return row
