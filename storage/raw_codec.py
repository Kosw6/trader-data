"""원본의 저장 표현만 변환한다. JSON 해석과 내용 해시는 호출자가 담당한다."""
from pathlib import PurePosixPath
from urllib.parse import unquote, urlsplit

from utils.compression.gzip_codec import (
    GzipError, MAX_DECOMPRESSED_BYTES, gzip_compress, gzip_decompress, is_gzip,
)


def encode_raw(data: bytes, suffix: str, compression: str = "gzip") -> tuple[bytes, str]:
    """새 원본을 압축하고 (저장 바이트, 확장자)를 반환한다. ZIP은 그대로 보존한다."""
    suffix = suffix.lstrip(".").lower()
    if compression not in {"gzip", "none"}:
        raise ValueError("RAW_STORAGE_COMPRESSION은 gzip 또는 none이어야 합니다.")
    if suffix == "gz" or suffix.endswith(".gz"):
        raise ValueError("이미 gzip인 입력 대신 압축 전 원본과 확장자를 전달해주세요.")
    if compression == "none" or suffix == "zip":
        return data, suffix
    # 쓸 수는 있지만 ETL에서는 읽을 수 없는 원본이 생기지 않게 같은 한도를 적용한다.
    if len(data) > MAX_DECOMPRESSED_BYTES:
        raise GzipError("압축 전 원본이 최대 허용 크기 32MiB를 초과했습니다.")
    return gzip_compress(data), suffix + ".gz"


def decode_raw(data: bytes, filename: str, *, max_output_bytes: int = MAX_DECOMPRESSED_BYTES) -> bytes:
    """경로 또는 URI의 확장자로 분기해 원본 바이트를 반환한다. 내용으로 경로를 추측하지 않는다."""
    # URI query의 .gz가 아닌 실제 파일 확장자만 사용한다. Windows 경로도 지원한다.
    path = str(filename).replace("\\", "/")
    if "://" in path:
        path = unquote(urlsplit(path).path)
    if PurePosixPath(path).suffix.lower() == ".gz":
        return gzip_decompress(data, max_output_bytes=max_output_bytes)
    if is_gzip(data):
        raise GzipError("파일 확장자와 gzip 내용이 일치하지 않습니다.")
    return data
