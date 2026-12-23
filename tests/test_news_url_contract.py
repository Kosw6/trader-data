"""공급자 클라이언트를 제거해도 RSS·GDELT의 URL 검사 계약이 유지되는지 확인한다."""
import io
import json
import zipfile
from xml.sax.saxutils import escape, quoteattr

import pytest
import requests

from collectors.news.gdelt_client import GdeltError, parse_doc, parse_gkg
from collectors.news.google_news_rss import parse_feed
from pipeline.news.news_collection import canonical_url


@pytest.fixture(autouse=True)
def reject_network(monkeypatch):
    """고정 입력의 파싱 검증 중 실제 HTTP 요청이 발생하면 실패시킨다."""
    def reject(*args, **kwargs):
        raise AssertionError('이 테스트는 외부 HTTP 요청을 허용하지 않습니다.')
    monkeypatch.setattr(requests.sessions.Session, 'request', reject)


def rss_document(link, publisher_home='https://publisher.example'):
    link_element = '' if link is None else f'<link>{escape(str(link))}</link>'
    source = f'<source url={quoteattr(publisher_home)}>Publisher</source>'
    return (
        '<rss><channel><item><title>NVIDIA news</title>'
        + link_element + source
        + '<pubDate>Fri, 30 Dec 2016 13:05:00 GMT</pubDate>'
        + '</item></channel></rss>'
    ).encode('utf-8')


def read_url(parser, value):
    """각 공개 파서의 결과에서 기사 URL을 읽고 거절 결과는 None으로 표현한다."""
    if parser == 'rss':
        result = parse_feed(rss_document(value))
        if not result['samples']:
            assert result['invalidItems'] == 1
            return None
        return result['samples'][0]['aggregatorUrl']
    if parser == 'gdelt_doc':
        raw = json.dumps({'articles': [{
            'url': value, 'title': 'NVIDIA news', 'seendate': '20161230T130500Z',
        }]}).encode('utf-8')
        try:
            return parse_doc(raw)[0]['url']
        except GdeltError as error:
            assert error.code == 'DOC_ARTICLE_SCHEMA_INVALID'
            return None
    if parser == 'gdelt_gkg':
        stamp = '20161230130500'
        fields = [''] * 27
        fields[0], fields[1], fields[3] = stamp + '-1', stamp, 'publisher.example'
        fields[4] = '' if value is None else str(value)
        fields[13] = 'nvidia;'
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, 'w') as output:
            output.writestr(stamp + '.gkg.csv', '\t'.join(fields) + '\n')
        result = parse_gkg(archive.getvalue(), stamp)
        if not result['samples']:
            assert result['invalidRows'] == 1
            return None
        return result['samples'][0]['url']
    if parser == 'canonical':
        try:
            return canonical_url(value)
        except ValueError as error:
            assert str(error) == 'NEWS_URL_INVALID'
            return None
    raise AssertionError(parser)


@pytest.mark.parametrize('parser', ['rss', 'gdelt_doc', 'gdelt_gkg', 'canonical'])
@pytest.mark.parametrize(('value', 'expected'), [
    ('https://example.org/story?a=1&api_token=demo&b=2#part', 'https://example.org/story?a=1&b=2'),
    ('https://example.org/story?API_KEY=demo&lang=ko&Token=demo&empty=', 'https://example.org/story?lang=ko&empty='),
    ('http://example.org/story?symbol=NVDA%20AAPL&q=a%2Bb', 'http://example.org/story?symbol=NVDA+AAPL&q=a%2Bb'),
    ('https://example.org/story?api%5Fkey=demo&keep=%EA%B0%80', 'https://example.org/story?keep=%EA%B0%80'),
    ('https://example.org/?authorization=x&key=x&access_token=x&apikey=x&token=x&symbol=NVDA', 'https://example.org/?symbol=NVDA'),
    ('javascript:alert(1)', None),
    ('file:///private', None),
    ('https://user:password@example.org/story', None),
    ('https://user@example.org/story', None),
    ('/relative/story', None),
    ('https://[invalid', None),
    ('', None),
    (None, None),
    (123, None),
])
def test_article_url_contract_is_preserved(parser, value, expected):
    assert read_url(parser, value) == expected


def test_rss_publisher_url_uses_the_same_filter():
    result = parse_feed(rss_document('https://example.org/story', 'https://publisher.example/?api_key=demo&lang=en#top'))
    assert result['samples'][0]['publisherHome'] == 'https://publisher.example/?lang=en'
