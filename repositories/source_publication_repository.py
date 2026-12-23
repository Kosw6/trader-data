"""수집용 원본 ID를 보존하며 정제 데이터용 출처를 게시한다. 커밋은 ETL이 담당한다."""
from collectors.common import content_hash
from repositories.data_schema import control_schema, data_schema, data_table


def is_published(connection, source):
    """다른 스키마의 원본이 이미 같은 주소·해시로 게시됐는지 확인한다."""
    if control_schema() == data_schema():
        return True
    with connection.cursor() as cursor:
        cursor.execute(f"""SELECT s.id FROM {data_table('source_object_origin')} o
            JOIN {data_table('source_object')} s ON s.id=o.source_object_id
            WHERE o.origin_schema=%s AND o.origin_source_object_id=%s
              AND s.provider=%s AND s.data_type=%s AND s.external_id=%s
              AND s.object_uri=%s AND s.content_hash=%s AND s.collected_at=%s
              AND s.processing_status='PROCESSED'""",
            (control_schema(), source['id'], source['provider'], source['data_type'], source['external_id'],
             source['object_uri'], source['content_hash'], source['collected_at']))
        return cursor.fetchone() is not None


def publish_source(connection, source):
    """출처 복사본과 원래 작업 ID의 연결을 반환한다. 작업 ID를 public 작업의 FK로 사용하지 않는다."""
    if control_schema() == data_schema():
        return source
    if (source['provider'], source['data_type']) not in {
        ('FRED', 'MACRO_OBSERVATION'), ('BLS', 'TIMESERIES'), ('BLS', 'RELEASE_CALENDAR')
    }:
        raise ValueError('UNSUPPORTED_SOURCE_PUBLICATION')
    identity = (source['provider'], source['data_type'], source['external_id'], source['storage_backend'],
                source['storage_key'], source['object_uri'], source['object_size'], source['content_hash'], source['collected_at'])
    key = content_hash({'policy': 'source-publication-v1', 'schema': control_schema(), 'sourceId': source['id']})
    with connection.cursor() as cursor:
        cursor.execute(f"""INSERT INTO {data_table('source_object')}
            (provider,data_type,external_id,storage_backend,storage_key,object_uri,object_size,
             content_hash,collected_at,dedupe_key,pipeline_job_item_id,processing_status,processing_attempt_count)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NULL,'PROCESSED',0)
            ON CONFLICT (dedupe_key) DO NOTHING RETURNING id""", (*identity, key))
        saved = cursor.fetchone()
        if saved:
            published_id = saved[0]
        else:
            cursor.execute(f"""SELECT id,provider,data_type,external_id,storage_backend,storage_key,
                object_uri,object_size,content_hash,collected_at FROM {data_table('source_object')}
                WHERE dedupe_key=%s FOR UPDATE""", (key,))
            previous = cursor.fetchone()
            if previous is None or tuple(previous[1:]) != identity:
                raise ValueError('SOURCE_PUBLICATION_CONFLICT')
            published_id = previous[0]
        cursor.execute(f"""INSERT INTO {data_table('source_object_origin')}
            (origin_schema,origin_source_object_id,source_object_id,origin_job_id,origin_job_item_id)
            VALUES (%s,%s,%s,%s,%s) ON CONFLICT (origin_schema,origin_source_object_id) DO NOTHING""",
            (control_schema(), source['id'], published_id, source.get('job_id'), source.get('pipeline_job_item_id')))
        cursor.execute(f"""SELECT source_object_id,origin_job_id,origin_job_item_id
            FROM {data_table('source_object_origin')} WHERE origin_schema=%s AND origin_source_object_id=%s""",
            (control_schema(), source['id']))
        if cursor.fetchone() != (published_id, source.get('job_id'), source.get('pipeline_job_item_id')):
            raise ValueError('SOURCE_PUBLICATION_ORIGIN_CONFLICT')
    # 양쪽 pipeline_job의 ID 공간은 다르다. 원래 작업 ID는 origin 표에서 보존한다.
    return {**source, 'id': published_id, 'job_id': None, 'pipeline_job_item_id': None}
