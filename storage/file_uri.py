"""로컬 file URI를 현재 OS의 절대 경로로 변환한다. 파일을 읽거나 호스트를 조회하지 않는다."""

from os import fsdecode
from pathlib import Path, PureWindowsPath
from urllib.parse import unquote_to_bytes, urlsplit


def file_uri_to_path(value: str) -> Path:
    """로컬 file URI를 URL 디코딩 한 번으로 절대 경로 객체로 바꾼다.

    인자: value: 원본 메타데이터의 file URI. 호스트가 있는 URI는 허용하지 않는다.
    반환: 현재 OS의 절대 Path. resolve, 허용 루트 검사와 파일 읽기는 호출자가 담당한다.
    예외: ValueError: file URI가 아니거나 호스트, NUL, 상대 경로가 포함된 경우.
    Python 3.12도 지원하므로 3.13부터 제공되는 Path.from_uri에 의존하지 않는다.
    """
    uri = urlsplit(value)
    if uri.scheme != 'file' or uri.netloc:
        raise ValueError('로컬 file URI가 필요합니다.')
    decoded = fsdecode(unquote_to_bytes(uri.path))
    if '\x00' in decoded:
        raise ValueError('파일 경로에 NUL을 사용할 수 없습니다.')
    if decoded.replace('\\', '/').startswith('//'):
        raise ValueError('네트워크 공유 경로는 허용하지 않습니다.')
    if isinstance(Path(), PureWindowsPath):
        # file:///C:/...의 URI 구분 슬래시만 제거한다. 퍼센트 문자는 다시 해석하지 않는다.
        if (len(decoded) >= 4 and decoded[0] == '/'
                and decoded[1].isascii() and decoded[1].isalpha()
                and decoded[2:4] == ':/'):
            decoded = decoded[1:]
    path = Path(decoded)
    if not path.is_absolute():
        raise ValueError('절대 파일 경로가 필요합니다.')
    return path
