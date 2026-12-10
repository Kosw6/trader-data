
import json
from pathlib import Path
from collectors.common import content_hash
from pipeline.recovery.durable_requests import CoordinationError
from storage.file_uri import file_uri_to_path
from storage.raw_codec import decode_raw, GzipError
def load_raw(cur, work_key, allowed_root, *, locking=True):
    cur.execute(
        "SELECT sources,contract FROM pipeline_recovery_raw_intent WHERE work_key=%s",
        (work_key,),
    )
    row = cur.fetchone()
    if not row:
        raise CoordinationError("review_required")
    sources, contract = row
    loaded = []
    for source in sources:
        cur.execute(
            "SELECT object_uri,object_size,content_hash,provider,data_type FROM source_object WHERE id=%s"
            + (" FOR SHARE" if locking else ""),
            (source["id"],),
        )
        meta = cur.fetchone()
        if not meta or meta[1:3] != (source["size"], source["hash"]):
            raise CoordinationError("contract_conflict")
        try:
            path = file_uri_to_path(meta[0]).resolve()
        except ValueError:
            raise CoordinationError("invalid_contract") from None
        if not path.is_relative_to(Path(allowed_root).resolve()):
            raise CoordinationError("invalid_contract")
        raw = path.read_bytes()
        if len(raw) != meta[1]:
            raise CoordinationError("contract_conflict")
        try:
            payload = json.loads(decode_raw(raw, path))
        except (GzipError, ValueError, UnicodeError):
            raise CoordinationError("contract_conflict") from None
        if content_hash(payload) != meta[2]:
            raise CoordinationError("contract_conflict")
        loaded.append((source, meta[3], meta[4], payload))
    return contract, loaded
