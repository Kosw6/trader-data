"""로컬 뉴스 메타데이터에 품질 표시를 부여한다. 진위 검증이나 투자 신호를 생성하는 모듈은 아니다."""
import hashlib,json,re
from datetime import datetime,timezone

def company_relevance(article,symbol,aliases):
    """공급자가 명시한 정확한 기업 식별 정보를 확인하고 단순 언급은 별도로 구분한다."""
    bound=any(e.get('symbol')==symbol and e.get('type')=='equity' and e.get('country')=='us' for e in article.get('entities',[]))
    pattern=re.compile(r'(?<![A-Za-z0-9])(?:'+'|'.join(re.escape(s) for s in [symbol,*aliases])+r')(?![A-Za-z0-9])',re.I)
    title=bool(pattern.search(article.get('title') or ''))
    excerpt=bool(pattern.search(' '.join(article.get(k) or '' for k in ['description','snippet'])))
    category='ENTITY_REVIEW_REQUIRED' if not bound else 'TITLE_MENTION' if title else 'EXCERPT_MENTION' if excerpt else 'PROVIDER_ASSOCIATION_ONLY'
    commentary=bool(re.search(r'\bprediction\b|\bovervalued\b|\bundervalued\b|\bDCF\b|\bbull\b|\bbear\b|\bP/E\b',article.get('title') or '',re.I))
    return dict(symbol=symbol,providerUsEquityIdentity=bound,category=category,
                primaryFeedCandidate=bound and title,relatedFeedCandidate=bound and not title,
                commentaryTitleHint=commentary,verifiedFact=False,verifiedPriceCause=False,
                explanation='Title/excerpt matching only. Relevance is not editorial quality, confirmed truth, or causal stock impact.')

def merge_observations(observations):
    """조회별 출처를 보존하고 다른 티커를 잃지 않으면서 연결 기업 정보를 합친다.

    같은 UUID의 핵심 메타데이터가 충돌하면 덮어쓰지 않고 격리한다.
    제목이 비슷해도 기사 UUID가 다르면 하나로 합치지 않는다.
    """
    result={}
    for case,article in observations:
        uid=article['uuid']
        if uid not in result:
            result[uid]=dict(article,entities=list(article.get('entities',[])),observedInCases=[],metadataConflicts=[])
        row=result[uid];row['observedInCases'].append(case)
        for k in ['title','url','published_at','language']:
            if article.get(k)!=row.get(k):row['metadataConflicts'].append(dict(case=case,field=k,alternative=article.get(k)))
        known={json.dumps(e,sort_keys=True) for e in row['entities']}
        for e in article.get('entities',[]):
            key=json.dumps(e,sort_keys=True)
            if key not in known:row['entities'].append(e);known.add(key)
    for row in result.values():
        row['observedInCases']=sorted(set(row['observedInCases']))
        row['metadataConsistent']=not row['metadataConflicts']
        row['event_date']=None;row['causal_stock_impact_verified']=False
    return sorted(result.values(),key=lambda a:(a['published_at'],a['uuid']),reverse=True)
