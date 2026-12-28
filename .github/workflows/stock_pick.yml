name: 每日主板选股推送钉钉

on:
  schedule:
    # UTC 01点 = 北京时间09:00，周一‑周五，只1条cron
    - cron: '0 1 * * 1‑5'
  workflow_dispatch:
    inputs:
      force_run:
        description: '非交易时间也强制运行测试(1=开启)'
        required: false
        default: '0'

permissions:
  contents: write

concurrency:
  group: stock‑pick‑${{ github.ref }}
  cancel‑in‑progress: true

jobs:
  run:
    runs‑on: ubuntu‑latest
    timeout‑minutes: 390
    steps:
      - name: 检出代码
        uses: actions/checkout@v4
        with:
          fetch‑depth: 0

      - name: 安装Python
        uses: actions/setup‑python@v5
        with:
          python‑version: '3.11'

      - name: 安装依赖
        run: |
          python ‑m pip install ‑‑upgrade pip
          pip install ‑r requirements.txt

      - name: 运行选股脚本（内部轮询）
        env:
          TZ: Asia/Shanghai
          DINGTALK_WEBHOOK: ${{ secrets.DINGTALK_WEBHOOK }}
          DINGTALK_SECRET: ${{ secrets.DINGTALK_SECRET }}
          DINGTALK_KEYWORD: 选股
          SEND_IF_EMPTY: "1"
          FORCE_RUN: ${{ github.event_name == 'workflow_dispatch' && inputs.force_run || '0' }}
        run: python stock_pick.py

      - name: 上传结果文件
        if: always()
        uses: actions/upload‑artifact@v4
        with:
          name: stock‑result
          path: |
            result_latest.csv
            result_all.csv
            analysis_latest.csv
            analysis_all.csv
            data/

      - name: 提交增量CSV结果
        if: always()
        run: |
          git config user.name "github‑actions[bot]"
          git config user.email "github‑actions[bot]@users.noreply.github.com"
          git add data/ *.csv || true
          if git diff ‑‑cached ‑‑quiet; then
            echo "无新变化，跳过commit"
          else
            git commit ‑m "选股更新 $(TZ=Asia/Shanghai date '+%Y‑%m‑%d %H:%M')"
            git pull ‑‑rebase origin main || true
            git push || echo "git推送冲突，忽略本次提交"
          fi
