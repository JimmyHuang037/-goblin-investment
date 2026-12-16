"""Build a current research snapshot. No history is inferred from today's universe."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from io import BytesIO
import json
import math
from pathlib import Path
import re
import sqlite3
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET
import zipfile

SZ = 'https://www.szse.cn/api/report/ShowReport?SHOWTYPE=xlsx&CATALOGID=1110&TABKEY=tab1'
SH = 'https://query.sse.com.cn/sseQuery/commonQuery.do?'
EM = 'https://datacenter-web.eastmoney.com/api/data/v1/get?'
QQ = 'https://qt.gtimg.cn/q='
SIZES = {'金融分类': 'industry', '总市值': 'cap', '流动比率': 'liquidity', '非流动负债': 'debt',
         '十年盈利': 'profit', '十年实施现金分红': 'dividend', '统一股本口径EPS增长': 'growth',
         'PE≤15': 'pe', 'PB≤1.5': 'pb', 'PE×PB≤22.5': 'joint', '原公告核验': 'review'}


def now():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def num(x):
    return type(x) in (int, float) and math.isfinite(x)


class Cache:
    def __init__(self, path, ttl):
        self.path, self.ttl = path, ttl
        with sqlite3.connect(path) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE IF NOT EXISTS cache (url TEXT PRIMARY KEY, utc TEXT NOT NULL, body BLOB NOT NULL)')

    def get(self, url, parse, referer):
        with sqlite3.connect(self.path) as db:
            old = db.execute('SELECT utc,body FROM cache WHERE url=?', (url,)).fetchone()
        if old and (datetime.now(timezone.utc)-datetime.fromisoformat(old[0])).total_seconds() < self.ttl:
            return parse(old[1]), {'url': url, 'fetched_at': old[0]}
        for i in range(3):
            try:
                with urlopen(Request(url, headers={'User-Agent': 'Mozilla/5.0', 'Referer': referer}), timeout=10) as resp:
                    raw = resp.read()
                value = parse(raw)
                stamp = now()
                with sqlite3.connect(self.path) as db:
                    db.execute('INSERT OR REPLACE INTO cache VALUES (?,?,?)', (url, stamp, raw))
                return value, {'url': url, 'fetched_at': stamp}
            except Exception as e:
                if i == 2:
                    raise RuntimeError(f'{type(e).__name__}: {e}') from e
                time.sleep(0.5 * 2**i)


def parse_sz(raw):
    with zipfile.ZipFile(BytesIO(raw)) as f:
        root = ET.fromstring(f.read('xl/worksheets/sheet1.xml'))
        shared = list(ET.fromstring(f.read('xl/sharedStrings.xml'))) if 'xl/sharedStrings.xml' in f.namelist() else []
    def text(el):
        if el.get('t') == 's':
            el = shared[int(el.findtext('{*}v'))]
        return ''.join(el.itertext()).strip()
    rows = [{re.match(r'[A-Z]+', el.get('r'))[0]: text(el) for el in row} for row in root.findall('.//{*}row')]
    if not rows or rows[0].get('E') != 'A股代码' or rows[0].get('R') != '所属行业' or len(rows) < 1000:
        raise ValueError('Unexpected SZSE workbook')
    return [dict(code=r['E'], name=r['F'], listed=r['G'], industry=r.get('R'), board=r['A'], exchange='SZ') for r in rows[1:] if re.fullmatch(r'\d{6}', r.get('E',''))]


def parse_sh(raw):
    data = json.loads(raw)
    rows = data['result']
    if len(rows) != int(data['pageHelp']['total']) or not rows:
        raise ValueError('Incomplete SSE listing')
    return [dict(code=r['A_STOCK_CODE'], name=r['SEC_NAME_CN'], listed=datetime.strptime(r['LIST_DATE'], '%Y%m%d').date().isoformat(),
                 industry=r.get('CSRC_CODE_DESC'), board='科创板' if r['STOCK_TYPE']=='8' else '主板', exchange='SH')
            for r in rows if re.fullmatch(r'\d{6}',r['A_STOCK_CODE']) and r.get('DELIST_DATE') in ('-',None,'')]


def parse_quotes(raw):
    result = {}
    for symbol, text in re.findall(r'v_([a-z0-9]+)="([^"]*)";', raw.decode('gb18030')):
        a = text.split('~')
        if len(a)<46 or a[2]!=symbol[2:] or not re.fullmatch(r'\d{14}', a[30]):
            continue
        try:
            price, cap, opened = float(a[3]), float(a[45]), float(a[5])
            d = datetime.strptime(a[30],'%Y%m%d%H%M%S')
        except ValueError:
            continue
        if all(num(n) and n>0 for n in [price,cap,opened]) and d.hour>=15:
            result[symbol] = dict(price=price, cap=cap, day=d.date().isoformat(), quote_time=d.isoformat(), cap_unit='亿元', currency='CNY')
    if not result:
        raise ValueError('No recognizable after-close quotes')
    return result


def em(cache, report, code, fields, cutoff, annual=False):
    def parse(raw):
        d = json.loads(raw)
        if d.get('code')==9201 and not d.get('result'):
            return []  # empty from this provider is not proof of absence
        r = d['result']
        if not d.get('success') or r['pages']>1:
            raise ValueError('Invalid or incomplete provider result')
        for x in r['data']:
            if x.get('SECUCODE')!=code:
                raise ValueError('Mismatched security code')
        return r['data']
    filters = f'(SECUCODE="{code}")(REPORT_DATE<=\'{cutoff}\')'
    if annual:
        filters += "(REPORT_DATE in ("+','.join(f"'{y}-12-31'" for y in range(int(cutoff[:4])-13,int(cutoff[:4])+1))+"))"
    if report == 'RPT_F10_FINANCE_GBALANCE':
        filters += f"(REPORT_DATE>='{int(cutoff[:4])-2}-01-01')"
    url = EM+urlencode(dict(reportName=report, columns=','.join(['SECUCODE','NOTICE_DATE','REPORT_DATE',*fields]),
                            filter=filters, pageSize=120, sortColumns='REPORT_DATE,NOTICE_DATE', sortTypes='-1,-1'))
    records, source = cache.get(url,parse,'https://data.eastmoney.com/')
    return [r for r in records if isinstance(r.get('NOTICE_DATE'),str) and r['REPORT_DATE'][:10]<=cutoff and
            r['REPORT_DATE'][:10] < r['NOTICE_DATE'][:10] < cutoff], source


def parse_history(raw, symbol, start, end):
    d = json.loads(raw)
    if d['code']!=0:
        raise ValueError('Historical quote request failed')
    rows = d['data'][symbol]['day']
    dates = [r[0] for r in rows]
    if dates!=sorted(set(dates)) or not all(start<=day<=end for day in dates):
        raise ValueError('Invalid historical quote dates')
    bars = [dict(date=r[0], open=float(r[1]), close=float(r[2]), high=float(r[3]), low=float(r[4]), volume_lots=float(r[5])) for r in rows]
    if any(not all(num(bar[k]) and bar[k]>0 for k in ('open','close','high','low','volume_lots')) or
           not bar['low'] <= min(bar['open'],bar['close']) <= max(bar['open'],bar['close']) <= bar['high'] for bar in bars):
        raise ValueError('Invalid OHLCV record')
    return bars


def income_series(rows):
    groups = {}
    for x in rows:
        day = x['REPORT_DATE'][:10]
        if day.endswith('-12-31'):
            groups.setdefault(day[:4],[]).append(x)
    # A conflicting revision is unknown until the underlying filings are reconciled.
    return {y: a[0] for y,a in groups.items() if len({(x['PARENT_NETPROFIT'],x['BASIC_EPS']) for x in a})==1}


def count_stages(rows):
    active = rows[:]
    result = []
    for name,key in SIZES.items():
        failed = sum(x['checks'].get(key)=='fail' for x in active)
        unknown = sum(x['checks'].get(key) not in ('pass','fail') for x in active)
        active = [x for x in active if x['checks'].get(key)=='pass']
        result.append(dict(stage=name, failed=failed, unknown=unknown, remaining=len(active)))
    return result


def valuation(price, recent_eps, bps):
    pe = price / recent_eps if recent_eps > 0 else None
    pb = price / bps if bps > 0 else None
    cents = math.floor(min(15*recent_eps, 1.5*bps, math.sqrt(22.5*recent_eps*bps))*100+1e-9) if pe and pb else None
    return {'pe': pe, 'pb': pb, 'product': pe*pb if pe and pb else None, 'max_price': cents/100 if cents is not None else None}


def screen(cache, r, quote, quote_src, asof, year):
    checks, gaps, sources = {}, {}, {'listing': r.pop('listing_source')}
    result = {**r,'checks':checks,'gaps':gaps,'sources':sources}
    def check(key, value, reason=None):
        checks[key] = 'unknown' if value is None else 'pass' if value else 'fail'
        if reason:
            gaps[key] = reason
    industry = r.get('industry')
    check('industry', '金融' not in industry if industry and industry!='-' else None)
    valid = quote and quote['day']==asof
    result['quote'] = quote if valid else None
    if quote_src: sources['quote']=quote_src
    check('cap', quote['cap']>=200 if valid else None, None if valid else '没有同日收盘行情')
    if checks['industry']=='fail' or checks['cap']=='fail':
        return result
    if not valid or checks['industry']=='unknown':
        return result
    code = r['code']+'.'+r['exchange']
    def fetch(key, *a, **kw):
        try:
            rows, sources[key] = em(cache,*a,**kw)
            return rows
        except RuntimeError as e:
            gaps[key] = str(e)
            return []
    # Require latest released consolidated period; conflicting same-period numbers are not selected.
    bal = fetch('balance','RPT_F10_FINANCE_GBALANCE', code,
                ['TOTAL_CURRENT_ASSETS','TOTAL_CURRENT_LIAB','TOTAL_NONCURRENT_LIAB','TOTAL_PARENT_EQUITY','SHARE_CAPITAL'],asof)
    if bal:
        latest = max(b['REPORT_DATE'] for b in bal)
        same = [b for b in bal if b['REPORT_DATE']==latest]
        if len({tuple(b.get(k) for k in ('TOTAL_CURRENT_ASSETS','TOTAL_CURRENT_LIAB','TOTAL_NONCURRENT_LIAB','TOTAL_PARENT_EQUITY','SHARE_CAPITAL')) for b in same})==1:
            result['balance'] = same[0]
    b = result.get('balance',{})
    ca, cl, debt = (b.get(k) for k in ('TOTAL_CURRENT_ASSETS','TOTAL_CURRENT_LIAB','TOTAL_NONCURRENT_LIAB'))
    credible = num(ca) and num(cl) and ca>=0 and cl>=0
    check('liquidity',ca>=2*cl if credible and cl>0 else None)
    check('debt',debt<=ca-cl if credible and num(debt) and debt>=0 else None)
    if checks['liquidity']=='fail' or checks['debt']=='fail':
        return result
    income = fetch('income','RPT_F10_FINANCE_GINCOME',code,['PARENT_NETPROFIT','BASIC_EPS'],asof,annual=True)
    profits = income_series(income)
    result['income'] = profits
    years = list(range(year-9,year+1))
    p = [profits.get(str(y),{}).get('PARENT_NETPROFIT') for y in years]
    check('profit', False if any(num(x) and x<=0 for x in p) else True if all(map(num,p)) else None)
    if checks['profit']=='fail':
        return result
    div = fetch('cash_distributions','RPT_SHAREBONUS_DET',code,
                ['PRETAX_BONUS_RMB','EX_DIVIDEND_DATE','ASSIGN_PROGRESS','EQUITY_RECORD_DATE'],asof)
    implemented = [d for d in div if d['ASSIGN_PROGRESS']=='实施分配' and num(d['PRETAX_BONUS_RMB']) and d['PRETAX_BONUS_RMB']>0 and
                   isinstance(d['EX_DIVIDEND_DATE'],str) and d['NOTICE_DATE'][:10]<=d['EX_DIVIDEND_DATE'][:10]<=asof]
    result['dividends'] = implemented
    absent = sorted(set(years)-{int(d['REPORT_DATE'][:4]) for d in implemented})
    check('dividend', True if not absent else None, f'尚未确认实施年度：{", ".join(map(str,absent))}' if absent else None)
    for k in ('growth','pe','pb','joint','review'):
        check(k,None,'需原公告确认普通股权益、股本变动及相同股本口径 EPS；禁止用未调整 EPS 代替')
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--asof', required=True, type=date.fromisoformat)
    p.add_argument('--year', required=True, type=int, help='fiscal year at end of screening window')
    p.add_argument('--out',type=Path,default=Path('web/market-data/current.json'))
    p.add_argument('--db',type=Path,default=Path('runtime/fetch.sqlite'))
    p.add_argument('--ttl',type=int,default=7200,help='raw response cache TTL in seconds')
    p.add_argument('--workers',type=int,choices=range(1,9),default=5)
    p.add_argument('--history',nargs=4,metavar=('SYMBOL','START','END','OUTPUT'),help='export validated, unadjusted OHLCV (one symbol, max 300 calendar days)')
    a = p.parse_args()
    if not 2000<=a.year<a.asof.year: p.error('Invalid fiscal year')
    a.db.parent.mkdir(parents=True,exist_ok=True)
    cache = Cache(a.db,a.ttl)
    def write(path,data):
        path.parent.mkdir(parents=True,exist_ok=True)
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(data,ensure_ascii=False,allow_nan=False),encoding='utf8')
        tmp.replace(path)
    if a.history:
        symbol,start,end,path=a.history
        if not re.fullmatch(r'(sh|sz|bj)\d{6}',symbol) or not 0<=(date.fromisoformat(end)-date.fromisoformat(start)).days<=300:
            p.error('Invalid symbol or dates')
        url='https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?'+urlencode({'param':f'{symbol},day,{start},{end},320,'})
        bars, source = cache.get(url,lambda raw:parse_history(raw,symbol,start,end),'https://gu.qq.com/')
        write(Path(path),dict(symbol=symbol,source=source,bars=bars))
        print(f'{len(bars)} unadjusted bars');return
    asof=a.asof.isoformat()
    with ThreadPoolExecutor(max_workers=a.workers) as pool:
        rows, src = cache.get(SZ,parse_sz,'https://www.szse.cn/')
        for r in rows: r['listing_source']=src
        for kind in (1,8):
            url=SH+urlencode({'sqlId':'COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L','STOCK_TYPE':kind,'type':'inParams','isPagination':'true',
                             'pageHelp.pageSize':1000,'pageHelp.pageNo':1,'pageHelp.beginPage':1,'pageHelp.endPage':1})
            batch, src=cache.get(url,parse_sh,'https://www.sse.com.cn/')
            for r in batch: r['listing_source']=src
            rows.extend(batch)
        if len({(r['exchange'],r['code']) for r in rows})!=len(rows):
            raise ValueError('Duplicate listing')
        rows.sort(key=lambda r:r['code'])
        symbols=[r['exchange'].lower()+r['code'] for r in rows]
        def quote_batch(syms):
            try:
                data, source=cache.get(QQ+','.join(syms),parse_quotes,'https://finance.qq.com/')
                return [(s,(data.get(s),source)) for s in syms]
            except RuntimeError as e:
                print(f'Quote batch {syms[0]}: {e}',flush=True)
                return []
        quotes=dict(x for batch in pool.map(quote_batch,[symbols[i:i+60] for i in range(0,len(symbols),60)]) for x in batch)
        print(f'{len(rows)} listings, {sum(bool(x[0]) and x[0]["day"]==asof for x in quotes.values())} same-day quotes',flush=True)
        results=list(pool.map(lambda r:screen(cache,r,*quotes.get(r['exchange'].lower()+r['code'],(None,None)),asof,a.year),rows))
    stages=count_stages(results)
    snapshot=dict(version=1,asof=asof, year=a.year, generated_at=now(), stages=stages, rows=results,
                  scope='沪深现役 A 股（不含北交所）；东方财富结构化初筛，未完成原公告复核；不可用于历史成分或回测。')
    write(a.out,snapshot)
    print(json.dumps(stages,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
