"""gzip 공통 함수의 입출력, 오류, 크기 제한과 실제 파일 크기를 검증한다.

DB, S3, 외부 API는 사용하지 않는다. 파일 비교는 가상 JSON을 임시 폴더에
저장해서 수행하며, 임시 폴더는 테스트가 끝나면 자동으로 정리한다.
"""

import gzip
import json
import tempfile
import unittest
import zlib
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

from utils.compression.gzip_codec import (
    GZIP_MAGIC,
    MAX_DECOMPRESSED_BYTES,
    GzipError,
    gzip_compress,
    gzip_decompress,
    is_gzip,
)


class GzipCodecTest(unittest.TestCase):
    """파일 저장 없이 메모리의 바이트만으로 압축 함수의 계약을 확인한다."""

    def test_compression_succeeds_and_standard_library_can_restore_it(self):
        """압축 결과를 파이썬 표준 함수로 풀어 원본과 같은지 확인한다."""
        # 준비: 한글을 포함한 JSON을 UTF-8 바이트로 만든다.
        original = '{"ticker":"NVDA","name":"엔비디아"}'.encode("utf-8")

        # 실행: 실제 공통 압축 함수를 호출한다.
        compressed = gzip_compress(original)

        # 검증: 우리 해제 함수와 별도로 표준 라이브러리로도 복원할 수 있어야 한다.
        self.assertIsInstance(compressed, bytes)
        self.assertTrue(compressed.startswith(GZIP_MAGIC))
        self.assertEqual(original, gzip.decompress(compressed))

    def test_bytes_bytearray_and_memoryview_are_supported(self):
        """지원한다고 선언한 바이트 타입은 모두 같은 원본으로 복원된다."""
        original = b"gzip input type contract"
        for data in (original, bytearray(original), memoryview(original)):
            with self.subTest(input_type=type(data).__name__):
                compressed = gzip_compress(data)
                for stored in (compressed, bytearray(compressed), memoryview(compressed)):
                    with self.subTest(compressed_type=type(stored).__name__):
                        restored = gzip_decompress(stored)
                        self.assertIsInstance(restored, bytes)
                        self.assertEqual(original, restored)

    def test_memoryview_elements_are_not_assumed_to_be_single_bytes(self):
        """요소 하나가 2바이트인 뷰도 실제 바이트 기준으로 처리한다."""
        original = b"ABCD"
        view = memoryview(original).cast("H")
        self.assertEqual(original, gzip_decompress(gzip_compress(view)))
        self.assertTrue(is_gzip(memoryview(b"\x1f\x8b\x00\x00").cast("H")))

    def test_empty_original_can_be_compressed_and_restored(self):
        """빈 원본을 압축한 정상 gzip과, 빈 압축 입력을 구분한다."""
        compressed = gzip_compress(b"")
        self.assertTrue(is_gzip(compressed))
        self.assertEqual(b"", gzip_decompress(compressed))

    def test_same_input_produces_same_compressed_bytes(self):
        """동일 실행 환경에서 수집 내용이 같으면 압축 결과도 같아야 한다."""
        original = b'{"provider":"KIS","ticker":"NVDA"}' * 10
        self.assertEqual(gzip_compress(original), gzip_compress(original))

    def test_compression_rejects_non_bytes_input(self):
        """문자열이나 딕셔너리는 호출자가 먼저 바이트로 변환해야 한다."""
        for data in ("text", {"ticker": "NVDA"}, None, 123):
            with self.subTest(input_type=type(data).__name__):
                with self.assertRaises(TypeError):
                    gzip_compress(data)

    def test_compression_failure_preserves_original_exception(self):
        """압축 엔진 오류는 모의로 발생시키고 공통 예외와 원인 보존을 검사한다."""
        errors = (OSError("압축 엔진 실패"), ValueError("설정 오류"), zlib.error())
        for error in errors:
            with self.subTest(error_type=type(error).__name__):
                # 정상 입력에서 흔치 않은 엔진 오류만 모의 처리한다.
                with patch(
                    "utils.compression.gzip_codec.gzip.compress",
                    side_effect=error,
                ):
                    with self.assertRaises(GzipError) as raised:
                        gzip_compress(b"valid input")
                self.assertIs(error, raised.exception.__cause__)
                self.assertIn(type(error).__name__, str(raised.exception))

    def test_decompression_accepts_standard_library_gzip(self):
        """우리 압축 함수가 만들지 않은 정상 gzip도 해제할 수 있다."""
        original = "다른 수집기가 만든 원본 JSON".encode("utf-8")
        compressed = gzip.compress(original, mtime=0)
        self.assertEqual(original, gzip_decompress(compressed))

    def test_decompression_rejects_plain_json_and_empty_compressed_input(self):
        """일반 JSON이나 빈 바이트는 gzip 해제 함수에서 거절한다."""
        for data in (b'{"ticker":"NVDA"}', b"not gzip", b""):
            with self.subTest(data=data):
                with self.assertRaises(GzipError):
                    gzip_decompress(data)

    def test_decompression_rejects_non_bytes_input(self):
        """압축 해제 함수도 바이트가 아닌 입력을 거절한다."""
        for data in ("text", {"ticker": "NVDA"}, None, 123):
            with self.subTest(input_type=type(data).__name__):
                with self.assertRaises(TypeError):
                    gzip_decompress(data)

    def test_truncated_gzip_is_rejected(self):
        """파일 뒷부분이 잘려 무결성을 확인할 수 없으면 실패해야 한다."""
        compressed = gzip.compress(b"original data" * 20, mtime=0)
        with self.assertRaises(GzipError) as raised:
            gzip_decompress(compressed[:-4])
        self.assertIsInstance(raised.exception.__cause__, EOFError)

    def test_corrupted_checksum_is_rejected(self):
        """정상 시작 표식이 있어도 CRC가 손상되면 결과를 반환하지 않는다."""
        compressed = bytearray(gzip.compress(b"original data" * 20, mtime=0))
        compressed[-8] ^= 0xFF  # gzip 끝부분에 있는 CRC의 한 바이트를 변경한다.
        self.assertTrue(is_gzip(compressed))
        with self.assertRaises(GzipError) as raised:
            gzip_decompress(compressed)
        self.assertIsInstance(raised.exception.__cause__, OSError)

    def test_outputs_below_and_exactly_at_limit_are_allowed(self):
        """허용 크기 미만과 정확히 같은 크기는 모두 반환한다."""
        self.assertEqual(32 * 1024 * 1024, MAX_DECOMPRESSED_BYTES)
        for size in (63, 64):
            with self.subTest(output_size=size):
                original = b"A" * size
                compressed = gzip.compress(original, mtime=0)
                self.assertEqual(
                    original,
                    gzip_decompress(compressed, max_output_bytes=64),
                )

    def test_output_one_byte_above_limit_is_rejected(self):
        """압축 파일이 작더라도 해제 결과가 한도를 1바이트 초과하면 거절한다."""
        compressed = gzip.compress(b"A" * 65, mtime=0)
        with self.assertRaises(GzipError) as raised:
            gzip_decompress(compressed, max_output_bytes=64)
        self.assertIn("초과", str(raised.exception))

    def test_concatenated_gzip_members_share_one_output_limit(self):
        """gzip 여러 개를 이어붙여도 전체 해제 결과에 한도를 적용한다."""
        compressed = gzip.compress(b"A" * 32, mtime=0) + gzip.compress(b"B" * 33, mtime=0)
        with self.assertRaises(GzipError):
            gzip_decompress(compressed, max_output_bytes=64)

    def test_output_limit_rejects_non_integer_and_boolean(self):
        """실수, 문자열, 불리언은 최대 크기 설정으로 허용하지 않는다."""
        compressed = gzip.compress(b"data", mtime=0)
        for limit in (1.5, "64", True, False, None):
            with self.subTest(limit=limit):
                with self.assertRaises(TypeError):
                    gzip_decompress(compressed, max_output_bytes=limit)

    def test_output_limit_must_be_positive(self):
        """0이나 음수 한도는 데이터 오류가 아닌 설정 오류로 반환한다."""
        compressed = gzip.compress(b"data", mtime=0)
        for limit in (0, -1):
            with self.subTest(limit=limit):
                with self.assertRaises(ValueError):
                    gzip_decompress(compressed, max_output_bytes=limit)

    def test_magic_detection_is_not_full_gzip_validation(self):
        """시작 표식만 있는 잘린 파일은 감지되지만 실제 해제에는 실패한다."""
        self.assertTrue(is_gzip(GZIP_MAGIC))
        for data in (b"", b"\x1f", b"{}", "text", None):
            with self.subTest(data=data):
                self.assertFalse(is_gzip(data))
        with self.assertRaises(GzipError):
            gzip_decompress(GZIP_MAGIC)


class GzipFileSizeTest(unittest.TestCase):
    """동일한 가상 JSON의 일반 파일과 gzip 파일을 실제로 저장해 비교한다."""

    def test_plain_json_and_gzip_file_sizes_are_printed_and_content_matches(self):
        """가상 주가 1,000행의 파일 크기, 절감 바이트, 절감률을 출력한다."""
        # 실제 KIS 응답이나 비용 측정 자료가 아닌, 반복 구조를 가진 고정 시험 자료다.
        start = date(2020, 1, 1)
        payload = {
            "provider": "KIS",
            "ticker": "NVDA",
            "description": "압축 비교를 위한 가상 주가 데이터",
            "prices": [
                {
                    "date": (start + timedelta(days=index)).isoformat(),
                    "open": f"{100 + index % 50}.00",
                    "high": f"{103 + index % 50}.50",
                    "low": f"{99 + index % 50}.25",
                    "close": f"{101 + index % 50}.25",
                    "volume": str(1000000 + index * 100),
                }
                for index in range(1000)
            ],
        }
        # 동일한 직렬화 결과를 두 방식으로 저장해야 공정하게 비교할 수 있다.
        raw = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        compressed = gzip_compress(raw)

        with tempfile.TemporaryDirectory(prefix="trader-gzip-test-") as directory:
            plain_path = Path(directory) / "prices.json"
            gzip_path = Path(directory) / "prices.json.gz"
            plain_path.write_bytes(raw)
            gzip_path.write_bytes(compressed)

            # len()의 예상치뿐 아니라 디스크에 저장된 실제 파일 길이도 확인한다.
            plain_size = plain_path.stat().st_size
            gzip_size = gzip_path.stat().st_size
            saved = plain_size - gzip_size
            reduction = saved / plain_size * 100

            print(
                "\n[가상 주가 JSON 1,000행, 실제 파일 크기 비교]\n"
                f"일반 JSON 파일: {plain_size:,} bytes ({plain_size / 1024:,.2f} KiB)\n"
                f"gzip 압축 파일: {gzip_size:,} bytes ({gzip_size / 1024:,.2f} KiB)\n"
                f"줄어든 크기: {saved:,} bytes\n"
                f"원본 대비 절감률: {reduction:.2f}%\n"
                "※ 이 절감률은 가상 시험 자료 기준이며 실제 수집 자료와 다를 수 있습니다.",
                flush=True,
            )

            self.assertEqual(len(raw), plain_size)
            self.assertEqual(len(compressed), gzip_size)
            self.assertLess(gzip_size, plain_size)
            restored = gzip_decompress(gzip_path.read_bytes())
            self.assertEqual(plain_path.read_bytes(), restored)
            self.assertEqual(payload, json.loads(restored))


if __name__ == "__main__":
    unittest.main()
