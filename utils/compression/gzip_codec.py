import gzip
import io
import zlib


GZIP_MAGIC = b"\x1f\x8b"
MAX_DECOMPRESSED_BYTES = 32 * 1024 * 1024


class GzipError(Exception):
    """gzip 압축 또는 해제 실패를 나타내는 공통 예외."""


def _format_gzip_error(action: str, err: Exception) -> str:
    """작업 설명과 원인 예외의 종류, 내용을 오류 메시지로 구성한다."""
    detail = str(err).strip()

    if detail:
        return f"{action}: {type(err).__name__}: {detail}"

    return f"{action}: {type(err).__name__}"


def is_gzip(data: bytes | bytearray | memoryview) -> bool:
    """gzip 시작 표식이 있는지 반환한다. 전체 데이터의 정상 여부는 검사하지 않는다."""
    if not isinstance(data, (bytes, bytearray, memoryview)):
        return False

    return bytes(data).startswith(GZIP_MAGIC)


def gzip_compress(data: bytes | bytearray | memoryview) -> bytes:
    """원본 바이트를 gzip으로 압축해 반환한다."""
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise TypeError("data는 bytes 계열이어야 합니다.")

    try:
        raw = bytes(data)

        return gzip.compress(
            raw,
            compresslevel=6,
            mtime=0,
        )
    except (OSError, ValueError, zlib.error) as err:
        raise GzipError(
            _format_gzip_error("gzip 압축에 실패했습니다", err)
        ) from err


def gzip_decompress(
    data: bytes | bytearray | memoryview,
    *,
    max_output_bytes: int = MAX_DECOMPRESSED_BYTES,
) -> bytes:
    """gzip 데이터를 지정한 크기 한도 내에서 해제해 반환한다.

    인자:
        data: 압축된 바이트 데이터.
        max_output_bytes: 압축 해제 결과의 최대 크기. 기본값은 32MiB.

    반환:
        압축 해제된 원본 바이트.

    예외:
        TypeError: 인자 타입이 올바르지 않은 경우.
        ValueError: 최대 크기가 양수가 아닌 경우.
        GzipError: gzip 형식이 아니거나, 손상됐거나, 크기 한도를 초과한 경우.
    """
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise TypeError("data는 bytes 계열이어야 합니다.")

    # bool도 int의 하위 타입이므로 별도로 거절한다.
    if isinstance(max_output_bytes, bool) or not isinstance(
        max_output_bytes, int
    ):
        raise TypeError("max_output_bytes는 정수여야 합니다.")

    if max_output_bytes <= 0:
        raise ValueError("max_output_bytes는 1 이상이어야 합니다.")

    try:
        compressed = bytes(data)

        if not is_gzip(compressed):
            raise GzipError("gzip 형식이 아닙니다.")

        # 압축 바이트를 파일처럼 읽을 수 있는 메모리 스트림으로 감싼다.
        with io.BytesIO(compressed) as source:
            with gzip.GzipFile(fileobj=source, mode="rb") as reader:
                # 전체를 해제하지 않고, 한도 초과를 판별할 만큼만 읽는다.
                # 만약 max_output_bytes = 32Byte이고 압축 해제된 compressed가 64Byte라면 64Byte를 읽지 않고 33byte까지만 읽고 판단한다.
                # 해당 방어 로직이 없으면 기준을 초과한 용량이 메모리에 올라오기 때문에
                raw = reader.read(max_output_bytes + 1)

        if len(raw) > max_output_bytes:
            raise GzipError(
                "압축 해제 결과가 최대 허용 크기 "
                f"{max_output_bytes:,}바이트를 초과했습니다."
            )

        return raw

    except (EOFError, OSError, ValueError, zlib.error) as err:
        raise GzipError(
            _format_gzip_error(
                "유효하지 않거나 손상된 gzip 데이터입니다",
                err,
            )
        ) from err
