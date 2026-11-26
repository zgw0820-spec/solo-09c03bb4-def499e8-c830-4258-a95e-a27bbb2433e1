#!/usr/bin/env bash
# 复现 3：故障时段 ERROR 追溯在月表被独占（模拟摘除 FINALIZE 持锁）时的行为：
#   - 单月等锁最多 800ms 即退让，不拖垮整次查询，其余月表照查照显示；
#   - 达到 N 条时，缺查月早于第 N 条 → 仍判定“查全”；晚于第 N 条 → “不完整”并列原因；
#   - 不足 N 条时必须查全时段，任何缺查都判定“不完整”；
#   - 缺表同样按缺查处理；参数校验（12 个自然月、含起不含止、N 1~100）。
# 用法: BASE_URL=http://localhost:8000 ./scripts/demo_table_lock.sh
set -euo pipefail
BASE="${BASE_URL:-http://localhost:8000}"

say()  { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
jget() { python3 -c "import sys,json;d=json.load(sys.stdin);print($1)"; }

# 取与状态接口中第一个（最旧的）挂接分区相邻的两个月份，以及对应 UTC 边界。
months() {
  curl -s "$BASE/api/state" | python3 -c "
import sys,json,datetime
d=json.load(sys.stdin)
ms=sorted(p['month'] for p in d['partitions'])
old=ms[0]
y,m=map(int,old.split('-'))
def shift(n):
    t=y*12+(m-1)+n
    return '%04d-%02d' % (t//12, t%12+1)
def bounds(month):
    y,m=map(int,month.split('-'))
    s=datetime.datetime(y,m,1,tzinfo=datetime.timezone.utc)
    u=datetime.datetime(y+(m//12), (m%12)+1,1,tzinfo=datetime.timezone.utc)
    return s.isoformat().replace('+00:00','Z'), u.isoformat().replace('+00:00','Z')
older=shift(-1); cur=ms[-1]
os_, oe = bounds(old); cs, ce = bounds(cur)
print('\n'.join([older, old, cur, os_, oe, cs, ce]))
"
}

scan() { # scan <gateway> <start> <end> <N>  打印结论摘要
  curl -s -G "$BASE/api/logs/errors" \
    --data-urlencode "gateway=$1" --data-urlencode "start=$2" \
    --data-urlencode "end=$3" --data-urlencode "limit=$4" | python3 -c "
import sys,json
d=json.load(sys.stdin)
print('  complete=%s returned=%s/%s elapsed=%sms nth_ts=%s' % (
    d['complete'], d['returned'], d['query']['limit'], d['elapsed_ms'], d['nth_ts']))
for m in d['months']:
    if m['scanned']:
        print('   -', m['month'], m['state'], '已查, ERROR=%d, 等锁%sms' % (m['returned'], m['lock_wait_ms']))
    else:
        tag = '影响结论' if any(g['month']==m['month'] for g in d['blocking_gaps']) else '不影响本次结论'
        print('   -', m['month'], m['state'], '缺查(%s) [%s]' % (m['reason'], tag))
"
}

say "0. 复位并补写本月日志（保证 gw-0 在两个月都有 ERROR）"
curl -s -X POST "$BASE/api/reset" | jget "d"
curl -s -X POST "$BASE/api/logs/generate" -H 'Content-Type: application/json' -d '{"count": 600}' >/dev/null
mapfile -t M < <(months)
OLDER="${M[0]}"; OLD="${M[1]}"; CUR="${M[2]}"
OLD_S="${M[3]}"; OLD_E="${M[4]}"; CUR_S="${M[5]}"; CUR_E="${M[6]}"
echo "旧月=$OLD（$OLD_S ~ $OLD_E） 本月=$CUR；更早的不存在月份=$OLDER"

say "1. 基线：无占锁，跨两个月追溯 gw-0 最近 20 条 ERROR（应 complete=true）"
scan gw-0 "$OLD_S" "$CUR_E" 20

say "2. 对旧月持 ACCESS EXCLUSIVE 锁（${OLD}，25 秒），等价 FINALIZE 占锁"
curl -s -X POST "$BASE/api/simulate/table-lock" -H 'Content-Type: application/json' \
  -d "{\"month\": \"$OLD\", \"seconds\": 25}" | jget "d"
sleep 1

say "3. 占锁中扫描，N=20：旧月等锁 ~800ms 退让；本月数据足够时仍 complete=true（缺查月早于第 N 条）"
scan gw-0 "$OLD_S" "$CUR_E" 20

say "4. 占锁中扫描，N=2：第 N 条在本月末、旧月上界早于第 N 条 → 旧月缺查不影响结论（complete 仍可能为 true）"
scan gw-0 "$OLD_S" "$CUR_E" 2

say "5. 只扫旧月且 N=100：除旧月外无其他数据源、必然不足 N → 不完整，提示查不全时段"
scan gw-0 "$OLD_S" "$OLD_E" 100

say "6. 参数校验：N 越界 / 范围超 12 个自然月 / 起止颠倒（均应 4xx）"
curl -s -o /dev/null -w "  N=0      -> HTTP %{http_code}\n" -G "$BASE/api/logs/errors" \
  --data-urlencode "gateway=gw-0" --data-urlencode "start=$OLD_S" \
  --data-urlencode "end=$CUR_E" --data-urlencode "limit=0"
curl -s -o /dev/null -w "  N=101    -> HTTP %{http_code}\n" -G "$BASE/api/logs/errors" \
  --data-urlencode "gateway=gw-0" --data-urlencode "start=$OLD_S" \
  --data-urlencode "end=$CUR_E" --data-urlencode "limit=101"
curl -s -o /dev/null -w "  超12个月 -> HTTP %{http_code}\n" -G "$BASE/api/logs/errors" \
  --data-urlencode "gateway=gw-0" --data-urlencode "start=2020-01-01T00:00:00Z" \
  --data-urlencode "end=$CUR_E" --data-urlencode "limit=20"
curl -s -o /dev/null -w "  起止颠倒 -> HTTP %{http_code}\n" -G "$BASE/api/logs/errors" \
  --data-urlencode "gateway=gw-0" --data-urlencode "start=$CUR_E" \
  --data-urlencode "end=$OLD_S" --data-urlencode "limit=20"

say "7. 取消占锁后重扫：旧月恢复可查，complete=true"
curl -s -X POST "$BASE/api/simulate/table-lock/cancel" | jget "d"
sleep 1
scan gw-0 "$OLD_S" "$CUR_E" 20

say "8. 缺表场景：$OLDER 月表本就不存在，扫描覆盖该月时按缺查登记并给出原因"
# 更早月份的上界 = 旧月起点；N 足够大、第 N 条晚于该上界 → 缺表不影响结论
scan gw-0 "$OLDER-01T00:00:00Z" "$OLD_E" 100
# 无数据网关必然不足 N：按规则必须查全时段，缺表月直接影响结论
echo "  -- 换无数据网关 gw-ghost（返回 0 条、不足 N）："
scan gw-ghost "$OLDER-01T00:00:00Z" "$CUR_E" 100

say "完成：800ms 退让、查全/不完整判定、影响结论月份、缺表与参数校验均已演示"
