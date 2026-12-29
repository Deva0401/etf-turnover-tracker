#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""汪汪队 ETF 跟踪器 · 每日收盘快照更新脚本

用法：
    python update_data.py                  # 用当日行情 + 交易所最新官方份额更新 data/snapshot.js
    python update_data.py --date 20261223  # 指定交易日（用于补跑）
    python update_data.py --cloud-sql out.sql  # 同时导出云服务份额同步 SQL（无需重新部署页面）
    python update_data.py --share-only --cloud-sql out.sql  # 次日早间补跑：只补官方份额与申赎，不动收盘行情

数据源（全部公开、免鉴权）：
    - 腾讯行情 qt.gtimg.cn          当日价、成交额、内外盘、实时份额参考
    - 新浪 5 分钟 K quotes.sina.cn  日内成交额分布、20 日均额、近 30 日成交额、尾盘占比
    - 上交所 ETF 基金规模查询        官方每日清算后总份额（TOT_VOL，万份）
    - 深交所 ETF 规模报表            官方每日清算后总份额（current_size，万份）

设计原则：
    1. 保留原快照的全部 24 只 ETF（core 20 + watch 4）及汇金历史标签。
    2. 份额历史只写交易所官方口径，并按官方 STAT_DATE / size_date 归位，
       不再用实时行情份额冒充当日收盘份额（行情商份额字段存在缓存冻结）。
    3. 每次运行自动回补最近约 45 天官方份额（深交所单页最多 20 条、上交所最近 12 个交易日），
       本地漏跑可自愈；真实缺数仍记录于 shares_gaps，不插值、不编造。
    4. 任一关键接口失败、最新官方份额不足 24 只或行情/日内分布不足 24 只时中止写入，
       不覆盖既有快照。
    5. 交易所 T 日份额于 T+1 早间定稿，故收盘同步之外另设 --share-only 早间补跑：
       只合并官方份额并按最新两个官方份额日重算申赎，保留 T 日收盘行情与日内分布。
"""

import argparse
import json
import os
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta

ROOT = os.path.dirname(os.path.abspath(__file__))
SNAP = os.path.join(ROOT, 'data', 'snapshot.js')

UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/120.0 Safari/537.36')
BJ = timezone(timedelta(hours=8))

# 09:35~11:30 + 13:05~15:00，共 48 个 5 分钟时点
SHAPE_TIMES = ['%02d:%02d' % (t // 60, t % 60)
               for t in list(range(9 * 60 + 35, 11 * 60 + 30 + 1, 5))
               + list(range(13 * 60 + 5, 15 * 60 + 1, 5))]


def fetch(url, encoding='utf-8', referer='', retries=4, timeout=20):
    last = None
    for attempt in range(retries):
        try:
            headers = {'User-Agent': UA}
            if referer:
                headers['Referer'] = referer
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read().decode(encoding, 'ignore')
        except Exception as e:
            last = e
            time.sleep(0.5 * (attempt + 1))
    raise RuntimeError('fetch failed: %s (%s)' % (url, last))


def load_snapshot():
    if not os.path.exists(SNAP):
        raise FileNotFoundError('缺少原始快照 data/snapshot.js，请先保留克隆文件')
    s = open(SNAP, encoding='utf-8').read()
    s = s[s.index('{'):].rstrip().rstrip(';')
    return json.loads(s)


def save_snapshot(snap):
    os.makedirs(os.path.dirname(SNAP), exist_ok=True)
    text = 'window.SNAPSHOT = ' + json.dumps(snap, ensure_ascii=False, separators=(',', ':')) + ';\n'
    tmp = SNAP + '.tmp'
    with open(tmp, 'w', encoding='utf-8', newline='\n') as f:
        f.write(text)
    os.replace(tmp, SNAP)
    return len(text)


def shares_history_note(H, all_codes):
    """份额历史口径说明：同时给出 24 支共同可比区间，避免不同样本数混入"""
    hk = sorted(H)
    full = [d for d in hk if all(H[d].get(c) is not None for c in all_codes)]
    if not full:
        return '连续日度份额记录范围 %s ~ %s（%d 个交易日，官方口径），暂无 24 支齐备日' % (hk[0], hk[-1], len(hk))
    return ('连续日度份额记录 %s ~ %s（%d 个交易日，官方口径）；'
            '全部 24 支共同可比区间 %s ~ %s（%d 个交易日），此前仅收录已有官方份额的标的，不混入不同样本数；'
            '缺失区间见 shares_gaps'
            % (hk[0], hk[-1], len(hk), full[0], full[-1], len(full)))


def write_cloud_sql(snap, path):
    shares_sql, amount_sql, metrics_sql = cloud_sql_statements(snap)
    with open(path, 'w', encoding='utf-8', newline='\n') as f:
        f.write('-- 1) 同步官方日度份额\n' + shares_sql + ';\n\n'
                '-- 2) 同步全天成交额\n' + amount_sql + ';\n\n'
                '-- 3) 同步当日指标\n' + metrics_sql + ';\n')
    print('云端同步 SQL 已生成：%s（共 3 条，通过云服务管理通道执行，无需重新部署页面）' % path)


def cloud_sql_statements(snap, days=3):
    """导出云服务同步 SQL：官方日度份额 + 全天成交额 + 当日指标（公开只读表，由管理通道写入）"""
    H = snap.get('shares_history', {})
    items = snap['items']
    all_codes = sorted(it['code'] for it in items)
    chosen = sorted(H)[-days:]
    svals = []
    for day in chosen:
        row = H[day]
        if not all(c in row for c in all_codes):
            continue
        for c in all_codes:
            svals.append("('%s','%s',%s)" % (day, c, row[c]))
    if not svals:
        raise RuntimeError('没有完整交易日份额可供云端同步')
    shares_sql = ('INSERT INTO etf_share_daily (trade_date, code, shares_yi) VALUES '
                  + ','.join(svals)
                  + ' ON CONFLICT (trade_date, code) DO UPDATE SET shares_yi = EXCLUDED.shares_yi')

    # 最近 days 个交易日全天成交额（来自新浪 5 分钟 K 汇总）
    # 个别标的可能因源头 5 分钟 K 缺数而少一日，按「已有行尽量写入、缺只跳过」处理，
    # 不因单只缺数阻塞份额与指标的云端同步
    amt_by_day = {}
    for it in items:
        for row in it.get('hist') or []:
            day = (row.get('date') or '').replace('-', '')
            if len(day) == 8 and row.get('amount_yi'):
                amt_by_day.setdefault(day, {})[it['code']] = row['amount_yi']
    avals = []
    for day in sorted(amt_by_day)[-days:]:
        row = amt_by_day[day]
        for c in all_codes:
            if c in row:
                avals.append("('%s','%s',%s)" % (day, c, row[c]))
    if not avals:
        raise RuntimeError('没有可用成交额数据可供云端同步')
    amount_sql = ('INSERT INTO etf_amount_daily (trade_date, code, amount_yi) VALUES '
                  + ','.join(avals)
                  + ' ON CONFLICT (trade_date, code) DO UPDATE SET amount_yi = EXCLUDED.amount_yi')

    metrics = {}
    for it in items:
        metrics[it['code']] = {k: it.get(k) for k in
                               ('avg20_yi', 'tail_ratio', 'tail_ratio_base', 'subscr_net_yi', 'price')}
    payload = {
        'trade_date': snap['trade_date'],
        'generated_at': snap['generated_at'],
        'prev_share_date': snap.get('prev_share_date'),
        'metrics': metrics,
    }
    pj = json.dumps(payload, ensure_ascii=False, separators=(',', ':')).replace("'", "''")
    metrics_sql = ("INSERT INTO etf_daily_metrics (trade_date, generated_at, payload) VALUES "
                   "('%s', '%s', '%s'::jsonb) ON CONFLICT (trade_date) DO UPDATE SET "
                   "generated_at = EXCLUDED.generated_at, payload = EXCLUDED.payload"
                   % (snap['trade_date'], snap['generated_at'], pj))
    return shares_sql, amount_sql, metrics_sql


def fetch_quotes(tcodes):
    out = {}
    for i in range(0, len(tcodes), 30):
        batch = tcodes[i:i + 30]
        raw = fetch('https://qt.gtimg.cn/q=' + ','.join(batch), encoding='gbk')
        for line in raw.splitlines():
            if '="' not in line:
                continue
            body = line.split('="', 1)[1].rstrip('"; ')
            a = body.split('~')
            if len(a) < 46:
                continue
            def num(idx):
                try:
                    return float(a[idx])
                except (ValueError, IndexError):
                    return 0.0
            shares = num(72) if len(a) > 72 else 0.0
            out[a[2]] = {
                'price': num(3), 'prev_close': num(4), 'pct': num(32),
                'amount_wan': num(37), 'amount_yi': num(37) / 1e4,
                'outer_lots': num(7), 'inner_lots': num(8),
                'turnover': num(38), 'mktcap_yi': num(45),
                'shares': shares, 'shares_yi': shares / 1e8,
                'ts': a[30] if len(a) > 30 else '',
                'date': (a[30] or '')[:8] if len(a) > 30 else '',
            }
    return out


def fetch_sina(item):
    """返回 (code, avg_shape, tail_ratio, tail_ratio_base, hist, avg20_yi, shape_days)"""
    url = ('https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_t=/'
           'CN_MarketDataService.getKLineData?symbol=' + item['tcode'] +
           '&scale=5&ma=no&datalen=1500')
    s = fetch(url)
    arr = json.loads(s[s.index('(') + 1:s.rindex(')')])
    by_day, vol_by_day = {}, {}
    for row in arr:
        day = row.get('day', '')[:10]
        hhmm = row.get('day', '')[11:16]
        try:
            amt = float(row.get('amount') or 0)
            vol = float(row.get('volume') or 0)
        except ValueError:
            continue
        by_day.setdefault(day, {})[hhmm] = amt
        vol_by_day.setdefault(day, {})[hhmm] = vol

    complete = []
    for day in sorted(by_day.keys()):
        m, mv = by_day[day], vol_by_day.get(day, {})
        # 低流动性标的某些 5 分钟时段无成交，新浪不返回该柱（并非缺数）。
        # 判据：须有 09:35 首柱与 15:00 末柱（据此排除窗口首日截断与盘中未收盘日），
        # 中间缺失时点视为该时段无成交、金额与成交量记 0。
        if '09:35' not in m or '15:00' not in m:
            continue
        tot = sum(m.get(t, 0.0) for t in SHAPE_TIMES)
        if tot <= 0:
            continue
        cum, sacc = 0.0, []
        for t in SHAPE_TIMES:
            cum += m.get(t, 0.0)
            sacc.append([t, round(cum / tot, 5)])
        tail = sum(m.get(t, 0.0) for t in SHAPE_TIMES[-6:]) / tot
        lots = sum(mv.get(t, 0.0) for t in SHAPE_TIMES) / 100.0   # 股 → 手
        complete.append({'date': day, 'amount_yi': round(tot / 1e8, 4),
                         'volume_lots': round(lots), 'shape': sacc, 'tail': tail})
    if not complete:
        return item['code'], None, None, None, [], 0, 0

    recent = complete[-20:]
    n = len(recent)
    avg_shape = [[t, round(sum(d['shape'][i][1] for d in recent) / n, 5)]
                 for i, t in enumerate(SHAPE_TIMES)]
    tail = round(recent[-1]['tail'], 4)
    tail_base = round(sum(d['tail'] for d in recent) / n, 4)
    hist = [{k: d[k] for k in ('date', 'amount_yi', 'volume_lots')}
            for d in complete[-30:]]
    avg20 = round(sum(d['amount_yi'] for d in recent) / n, 4)
    return item['code'], avg_shape, tail, tail_base, hist, avg20, n


def fetch_sse_shares(code):
    """上交所 ETF 基金规模（最近 12 条，单位：亿份）"""
    url = ('https://query.sse.com.cn/commonQuery.do?' + urllib.parse.urlencode({
        'sqlId': 'COMMON_SSE_ZQPZ_ETFZL_ETFJBXX_JJGM_MOREN_L',
        'SEC_CODE': code, 'isPagination': 'true', 'pageHelp.pageSize': '12',
    }))
    ref = 'https://www.sse.com.cn/assortment/fund/list/etfinfo/basic/index.shtml?FUNDID=' + code
    d = json.loads(fetch(url, referer=ref))
    out = {}
    for r in d.get('pageHelp', {}).get('data') or []:
        day = (r.get('STAT_DATE') or '').replace('-', '')
        if len(day) == 8 and r.get('SEC_CODE') == code:
            try:
                val = float(r['TOT_VOL']) / 1e4   # 万份 → 亿份
                if val > 0:
                    out[day] = round(val, 4)
            except (ValueError, TypeError, KeyError):
                continue
    return out


def fetch_szse_shares(code, start_date, end_date):
    """深交所 ETF 规模（指定日期区间，单位：亿份；单次最多 6 个月）"""
    q = {'SHOWTYPE': 'JSON', 'CATALOGID': 'scsj_fund_jjgm', 'jjlb': 'ETF',
         'PAGENO': '1', 'txtDm': code, 'txtStart': start_date, 'txtEnd': end_date}
    url = 'https://www.szse.cn/api/report/ShowReport/data?' + urllib.parse.urlencode(q)
    d = json.loads(fetch(url, referer='https://www.szse.cn/market/fund/volume/etf/'))
    out = {}
    for tab in d:
        for r in tab.get('data') or []:
            if r.get('fund_code') != code:
                continue
            day = (r.get('size_date') or '').replace('-', '')
            try:
                val = float(str(r['current_size']).replace(',', '')) / 1e4  # 万份 → 亿份
                if val > 0:
                    out[day] = round(val, 4)
            except (ValueError, TypeError, KeyError):
                continue
    return out


def fetch_official_shares(all_codes, end_date):
    """抓取两所官方日度份额，返回 {YYYYMMDD: {code: 亿份}}"""
    end_iso = '%s-%s-%s' % (end_date[:4], end_date[4:6], end_date[6:8])
    start_dt = datetime.strptime(end_date, '%Y%m%d') - timedelta(days=45)
    start_iso = start_dt.strftime('%Y-%m-%d')
    out = {}
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = {}
        for code in all_codes:
            if code.startswith('5'):
                futs[ex.submit(fetch_sse_shares, code)] = code
            else:
                futs[ex.submit(fetch_szse_shares, code, start_iso, end_iso)] = code
        for f in as_completed(futs):
            code = futs[f]
            try:
                rows = f.result()
            except Exception as e:
                print('      官方份额失败 %s：%s' % (code, e))
                continue
            for day, val in rows.items():
                out.setdefault(day, {})[code] = val
    return out


def run_share_only(snap, all_codes, cloud_sql_path, date_arg=''):
    """次日早间补跑：交易所 T 日份额于 T+1 早间定稿，只补官方份额与申赎，不动收盘行情"""
    end_date = date_arg or datetime.now(BJ).strftime('%Y%m%d')
    print('[早间份额补跑] 拉取沪深交易所官方日度份额（截至 %s）...' % end_date)
    official = fetch_official_shares(all_codes, end_date)
    if not official:
        raise RuntimeError('官方份额接口无返回，拒绝写入')
    today = datetime.now(BJ).strftime('%Y%m%d')
    future = [d for d in official if d > today]
    if future:
        raise RuntimeError('官方份额出现晚于当日的日期 %s，拒绝写入' % max(future))
    latest_official = max(official)
    if len(official[latest_official]) < len(all_codes):
        raise RuntimeError('最新官方份额 %s 仅 %d/%d 只，拒绝写入'
                           % (latest_official, len(official[latest_official]), len(all_codes)))
    # 只合并 24/24 完整的交易日，部分缺数日不覆盖既有历史
    ok_days = sorted(d for d, row in official.items() if len(row) == len(all_codes))
    H = snap.setdefault('shares_history', {})
    for day in ok_days:
        H[day] = official[day]
    full_days = sorted(d for d, row in H.items() if len(row) == len(all_codes))
    if len(full_days) < 2:
        raise RuntimeError('24 支齐备交易日不足 2 日，拒绝写入')
    last_day, prev_day = full_days[-1], full_days[-2]
    gap_free = not (snap.get('shares_gaps') or [])
    ready = (last_day == snap['trade_date']) and gap_free
    for it in snap['items']:
        c = it['code']
        ps, cs = H[prev_day].get(c), H[last_day].get(c)
        it['prev_shares'] = round(ps * 1e8) if ps is not None else None
        it['prev_share_date'] = prev_day if ps is not None else None
        it['subscr_net_yi'] = (round((cs - ps) * it['price'], 2)
                               if (ready and ps is not None and cs is not None and it.get('price')) else None)
    snap['prev_share_date'] = prev_day if ready else last_day
    snap['generated_at'] = datetime.now(BJ).strftime('%Y-%m-%d %H:%M:%S')
    notes = snap.setdefault('data_notes', {})
    notes['shares_history'] = shares_history_note(H, all_codes)
    size = save_snapshot(snap)
    print('完成：%s，快照 %d 字节，24 支齐备 %d 日（最新 %s，申赎基准 %s，%s）'
          % (SNAP, size, len(full_days), last_day, prev_day, '申赎已重算' if ready else '申赎待收盘同步对齐'))
    if cloud_sql_path:
        write_cloud_sql(snap, cloud_sql_path)
    if not ready:
        print('提示：最新官方份额 %s 与快照交易日 %s 不一致，申赎留待收盘同步后重算'
              % (last_day, snap['trade_date']))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--date', default='', help='交易日 YYYYMMDD，默认腾讯行情返回日期')
    ap.add_argument('--cloud-sql', default='', help='导出云服务份额同步 SQL 到指定文件')
    ap.add_argument('--share-only', action='store_true',
                    help='次日早间补跑：只补官方份额与申赎，不覆盖收盘行情与日内分布')
    args = ap.parse_args()

    snap = load_snapshot()
    items = snap['items']
    assert len(items) == 24, 'ETF 数量不是 24，已中止以防误覆盖'
    assert len({it['code'] for it in items}) == 24, 'ETF 代码重复'
    all_codes = [it['code'] for it in items]

    if args.share_only:
        run_share_only(snap, all_codes, args.cloud_sql, args.date)
        return

    print('[1/4] 拉取腾讯行情（24 只）...')
    quotes = fetch_quotes([it['tcode'] for it in items])
    trade_date = args.date or max((q['date'] for q in quotes.values() if q['date']), default='')
    if len(trade_date) != 8:
        raise RuntimeError('无法从行情接口确定交易日，请用 --date 指定')
    print('      交易日:', trade_date)

    print('[2/4] 拉取新浪 5 分钟 K（日内分布 / 20 日均额 / 近 30 日成交额 / 尾盘占比）...')
    sina = {}
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = {ex.submit(fetch_sina, it): it['code'] for it in items}
        for f in as_completed(futs):
            try:
                res = f.result()
                sina[res[0]] = res
            except Exception as e:
                print('      新浪K线失败 %s：%s' % (futs[f], e))
                sina[futs[f]] = (futs[f], None, None, None, [], 0, 0)

    print('[3/4] 拉取沪深交易所官方日度份额...')
    official = fetch_official_shares(all_codes, trade_date)
    # 最新官方日期必须 24/24 全覆盖，缺任一标的一律中止，禁止静默回退到更早日期
    future = [d for d in official if d > trade_date]
    if future:
        raise RuntimeError('官方份额出现晚于行情日的日期 %s，拒绝写入' % max(future))
    if not official:
        raise RuntimeError('官方份额接口无返回，拒绝写入')
    latest_official = max(official)
    if len(official[latest_official]) < len(all_codes):
        raise RuntimeError('最新官方份额 %s 仅 %d/%d 只，拒绝写入'
                           % (latest_official, len(official[latest_official]), len(all_codes)))
    # 只合并 24/24 完整的交易日，部分缺数日不覆盖既有历史
    ok_days = sorted(d for d, row in official.items() if len(row) == len(all_codes))
    print('      官方份额 %d 个完整交易日，最新 %s（%d/%d 只）'
          % (len(ok_days), latest_official, len(official[latest_official]), len(all_codes)))

    print('[4/4] 合并快照...')
    H = snap.setdefault('shares_history', {})
    for day in ok_days:
        H[day] = official[day]

    share_days = sorted(H)
    today_share_ready = (latest_official == trade_date)
    # 当日官方份额已公布时，对比上一交易日；未公布时，以最新官方份额日作为基准（当日申赎留空）
    prev_day = (share_days[-2] if len(share_days) >= 2 else None) if today_share_ready else latest_official

    updated = 0
    shape_cnt = 0
    for it in items:
        q = quotes.get(it['code'])
        if q:
            it.update(q)
            updated += 1
        _, shape, tail, tail_base, hist, avg20, nday = sina.get(
            it['code'], (it['code'], None, None, None, [], 0, 0))
        if shape:
            it['shape'] = shape
            it['tail_ratio'] = tail
            it['tail_ratio_base'] = tail_base
            shape_cnt += 1
        if hist:
            it['hist'] = hist
        if avg20:
            it['avg20_yi'] = avg20

        # 申赎基准：上一官方份额日；仅当日官方份额已公布时计算日度申赎（全部 24 支）
        ps = H.get(prev_day, {}).get(it['code'])
        it['prev_shares'] = round(ps * 1e8) if ps is not None else None
        it['prev_share_date'] = prev_day if ps is not None else None
        if today_share_ready and ps is not None and it.get('shares'):
            cs = H[trade_date].get(it['code'])
            it['subscr_net_yi'] = (round((cs - ps) * it['price'], 2)
                                   if cs is not None else None)
        else:
            it['subscr_net_yi'] = None

    if updated != 24 or shape_cnt != 24:
        raise RuntimeError('数据不完整：行情 %d/24，日内分布 %d/24，拒绝写入' % (updated, shape_cnt))

    # 用新浪完整交易日序列做交易日历，检测真实缺数（官方份额已自动回补最近 45 天）
    cal = sorted({row['date'].replace('-', '')
                  for res in sina.values() for row in res[4]})
    between = [d for d in cal if prev_day and latest_official and prev_day < d < latest_official]
    gap = bool(between)
    snap['generated_at'] = datetime.now(BJ).strftime('%Y-%m-%d %H:%M:%S')
    snap['trade_date'] = trade_date
    snap['prev_share_date'] = prev_day if not gap else None
    snap['source'] = ('腾讯行情公开接口 qt.gtimg.cn（实时量价）；'
                      '新浪 5 分钟 K quotes.sina.cn（日内成交额分布、20 日均额、近 30 日成交额、尾盘占比）；'
                      '上交所 ETF 基金规模查询与深交所 ETF 规模报表（官方每日清算后总份额）')
    gaps = snap.setdefault('shares_gaps', [])
    if gap and between:
        gs, ge = between[0], between[-1]
        for g in gaps:
            a, b = g.get('start', ''), g.get('end', '')
            if a and b and ge >= a and gs <= b:
                g['start'] = min(a, gs)
                g['end'] = max(b, ge)
                break
        else:
            gaps.append({
                'start': gs, 'end': ge,
                'reason': '该区间交易所官方份额缺失（未插值、未编造）；'
                          '下次运行将尝试自动回补。'
            })
    # 已由官方接口回补的旧断档及时清除，避免图表继续误报
    backfill_end = ok_days[-1] if ok_days else latest_official
    gaps[:] = [g for g in gaps if not (g.get('start') and g['start'] <= backfill_end)]
    snap.pop('shares_gap', None)
    snap['data_notes'] = {
        'avg20_yi': '最近 20 个完整交易日全天成交额均值（新浪 5 分钟 K 汇总）',
        'shape': '最近 20 个完整交易日 09:35~15:00 日内累计成交额占比均值',
        'tail_ratio': '最近完整交易日尾盘半小时成交额占比',
        'tail_ratio_base': '最近 20 个完整交易日尾盘半小时成交额占比均值',
        'hist': '最近 30 个完整交易日成交额',
        'subscr_net_yi': '仅在当日官方份额已公布且存在连续上一交易日官方份额时计算，口径为份额差×当日价',
        'shares_history': shares_history_note(H, all_codes),
        'huijin_yi': '2025 年报历史标签，2026-05-01 起定期报告不再强制披露前十大持有人，不可更新',
    }

    size = save_snapshot(snap)
    print('完成：%s，快照 %d 字节，24 只 ETF，shares_history %d 日（最新 %s）'
          % (SNAP, size, len(H), latest_official))
    if args.cloud_sql:
        write_cloud_sql(snap, args.cloud_sql)
    if gap:
        print('提示：检测到份额历史断档 %s → %s，已在 shares_gaps 中显式标注' % (between[0], between[-1]))


if __name__ == '__main__':
    main()
