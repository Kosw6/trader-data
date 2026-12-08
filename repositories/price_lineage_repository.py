"""KIS 가격과 원본의 계보 연결을 저장한다. 기존 안정 키·변환기 이름·버전·SQL 계약을 유지한다."""

from collectors.common import build_target_record_key


def price_bar_target_key(bar_record):
    """price_bar의 DB PK가 달라져도 같은 봉을 식별할 수 있는 안정 키를 만든다."""
    return build_target_record_key(
        bar_record.get("target_table", "price_bar"),
        {
            "asset_id": bar_record["asset_id"],
            "source": bar_record["source"],
            "interval": bar_record["interval"],
            "bar_time": bar_record["bar_time"].isoformat(),
        },
    )


def upsert_price_bar_lineage(cursor, source_object_id, upserted_bars, processed_at):
    """KIS source_object와 upsert된 price_bar row를 record_lineage로 연결한다."""
    if not upserted_bars:
        return 0

    from psycopg2.extras import execute_values

    rows = [
        (
            source_object_id,
            bar.get("target_table", "price_bar"),
            bar["id"],
            price_bar_target_key(bar),
            "kis_price_worker",
            "v2",
            bar.get("content_hash"),
            processed_at,
        )
        for bar in upserted_bars
    ]
    execute_values(
        cursor,
        """
        INSERT INTO record_lineage (
            source_object_id, target_table, target_record_id, target_record_key,
            transformer_name, transformer_version, output_hash, processed_at
        ) VALUES %s
        ON CONFLICT (
            source_object_id,
            target_table,
            target_record_key,
            transformer_name,
            transformer_version
        )
        DO UPDATE SET
            target_record_id = EXCLUDED.target_record_id,
            output_hash = EXCLUDED.output_hash,
            processed_at = EXCLUDED.processed_at
        """,
        rows,
        page_size=500,
    )
    return len(rows)
