"""KIS 수집에 필요한 종목 식별 정보와 기존 가격의 최신 거래일을 조회한다. 호출자의 연결·트랜잭션을 사용한다."""


def load_asset(connection, asset_id):
    """DB asset id로 현재 KIS provider symbol을 조회한다."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                a.id,
                a.ticker,
                a.name,
                a.asset_type,
                a.exchange,
                a.currency,
                aps.provider_exchange_code,
                aps.provider_symbol
            FROM asset a
            JOIN asset_provider_symbol aps
              ON aps.asset_id = a.id
             AND aps.provider = 'KIS'
             AND aps.is_current = TRUE
            WHERE a.id = %s
              AND a.active = TRUE
            """,
            (asset_id,),
        )
        row = cursor.fetchone()

    if row is None:
        return None
    return {
        "asset_id": row[0],
        "ticker": row[1],
        "name": row[2],
        "asset_type": row[3],
        "exchange": row[4],
        "currency": row[5],
        "provider_exchange_code": row[6],
        "provider_symbol": row[7],
    }


def load_latest_price_bar_date(connection, asset_id, source, interval):
    """asset/source/interval 기준으로 DB에 저장된 가장 최신 일봉 날짜를 조회한다."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT MAX(bar_time)::date
            FROM price_bar
            WHERE asset_id = %s
              AND source = %s
              AND "interval" = %s
            """,
            (asset_id, source, interval),
        )
        row = cursor.fetchone()
    return row[0] if row else None
