#!/usr/bin/env python3
"""Print saved local rate-limit evidence; no network, settings or account reads."""
import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.common.rate_limit import RateLimitGate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--venue', choices=('arcus', 'lighter', 'lighter_rh'), default='arcus')
    parser.add_argument('--limit', type=int, default=2)
    args = parser.parse_args()
    hosts = {'arcus': 'https://api.arcus.xyz', 'lighter': 'https://mainnet.zklighter.elliot.ai',
             'lighter_rh': 'https://api.rh.lighter.xyz'}
    path = RateLimitGate(hosts[args.venue]).path.with_suffix('.rate-incidents.json')
    if not path.exists():
        print('尚无已保存的限流现场。新统计需在执行进程重新启动后采集。')
        return
    if path.stat().st_size > 1048576:
        raise ValueError('诊断文件超过读取上限')
    rows = json.loads(path.read_text())
    print(json.dumps({'venue': args.venue, 'file': str(path),
                      'incidents': rows[-max(1, min(args.limit, 12)):]}, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
