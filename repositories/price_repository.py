from psycopg2.extras import execute_values
from datetime import datetime, time, timezone


def mark_repaired_quality_issues(cursor, rows, source, interval):
    """정상 재조회로 교체된 가격 행의 기존 품질 이슈를 해결 상태로 닫는다."""
    if not rows:
        return
    values = [
        (
            row["asset_id"],
            source,
            interval,
            datetime.combine(row["trade_date"], time.min, tzinfo=timezone.utc),
        )
        for row in rows
    ]
    query = """
        WITH repaired(asset_id, source, "interval", bar_time) AS (VALUES %s)
        UPDATE price_bar_quality_issue issue
        SET issue_status = 'RESOLVED',
            resolved_at = CURRENT_TIMESTAMP,
            last_seen_at = CURRENT_TIMESTAMP,
            resolution_source = repaired.source,
            resolution_note = 'Provider refetch returned a valid OHLCV bar'
        FROM repaired
        WHERE issue.asset_id = repaired.asset_id
          AND issue.source = repaired.source
          AND issue."interval" = repaired."interval"
          AND issue.bar_time = repaired.bar_time
          AND issue.issue_status <> 'RESOLVED'
    """
    execute_values(cursor, query, values, page_size=500)


def upsert_price_bars(connection, rows, source, interval, currency, return_records=False):
    """검증된 복구 값을 price_bar 업무키로 멱등 UPSERT하고 반영 건수를 반환한다."""
    if not rows:
        return [] if return_records else 0
    if any(row.get("provider_adjusted", False) is not False for row in rows):
        raise ValueError("수정주가는 일반 가격 테이블에 저장할 수 없습니다.")
    values = [
        (
            row["asset_id"],
            source,
            interval,
            datetime.combine(row["trade_date"], time.min, tzinfo=timezone.utc),
            row["open"],
            row["high"],
            row["low"],
            row["close"],
            None,
            row["volume"],
            currency,
            row["collected_at"],
            row["content_hash"],
            "VALID",
            "FULL_OHLC",
            row["collected_at"],
        )
        for row in rows
    ]
    query = """
        INSERT INTO price_bar (
            asset_id, source, "interval", bar_time,
            open, high, low, close, adjusted_close, volume,
            currency, collected_at, content_hash,
            quality_status, display_policy, quality_checked_at
        ) VALUES %s
        ON CONFLICT (asset_id, source, "interval", bar_time)
        DO UPDATE SET
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            volume = EXCLUDED.volume,
            currency = EXCLUDED.currency,
            collected_at = EXCLUDED.collected_at,
            content_hash = EXCLUDED.content_hash,
            quality_status = EXCLUDED.quality_status,
            display_policy = EXCLUDED.display_policy,
            quality_checked_at = EXCLUDED.quality_checked_at
    """
    if return_records:
        query += """
        RETURNING id, asset_id, source, "interval", bar_time, content_hash
        """
    with connection.cursor() as cursor:
        returned = execute_values(
            cursor,
            query,
            values,
            page_size=500,
            fetch=return_records,
        )
        mark_repaired_quality_issues(cursor, rows, source, interval)
    if return_records:
        return [
            {
                "id": row[0],
                "asset_id": row[1],
                "source": row[2],
                "interval": row[3],
                "bar_time": row[4],
                "content_hash": row[5],
            }
            for row in returned
        ]
    return len(rows)