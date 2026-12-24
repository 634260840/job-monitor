name: 小韩MA买入监控

on:
  schedule:
    # UTC 01:45 = 北京时间 09:45
    - cron: "45 1 * * 1-5"
  workflow_dispatch:

permissions:
  contents: write

jobs:
  monitor:
    runs-on: ubuntu-latest
    timeout-minutes: 45

    steps:
      - name: 检出仓库
        uses: actions/checkout@v4

      - name: 安装 Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: 安装依赖
        run: |
          python -m pip install --upgrade pip
          python -m pip install requests pandas numpy

      - name: 检查依赖
        run: |
          python -c "import requests, pandas, numpy; print('dependencies ok')"

      - name: 运行监控
        env:
          PUSH_URL: ${{ secrets.PUSH_URL }}
          PUSH_SECRET: ${{ secrets.PUSH_SECRET }}

          FORCE_TRADING_TIME: "true"
          SCAN_ONCE: "true"
          ALLOW_ONLINE_DAILY: "true"
          AUTO_UPDATE_LOCAL_DATA: "true"

          TDX_RELEASE_URL: "https://github.com/634260840/job-monitor/releases/download/tdx-data/hsjday.zip"
          TDX_SHA256: "cc5cc66e08ee1617aa1011288199f7b98fef8ea13cd0ab74131b84b5b89fa90c"

          TDX_DIR: ${{ github.workspace }}/data/tdx
          UNIVERSE_FILE: ${{ github.workspace }}/data/cache_all/universe.csv
          META_FILE: ${{ github.workspace }}/data/cache_all/stock_meta.csv
          SEEN_FILE: ${{ github.workspace }}/data/seen_xiaohan_ma.json
          SIGNAL_CSV: ${{ github.workspace }}/data/signals.csv
        run: python monitor_ma.py

      - name: 提交信号和状态
        if: always()
        run: |
          git config user.name "github-actions[bot]"
          git config user.email "41898282+github-actions[bot]@users.noreply.github.com"
          git add data
          git diff --cached --quiet || git commit -m "更新MA监控状态与信号"
          git pull --rebase || true
          git push || true
