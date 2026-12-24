name: 小韩MA买入监控3

on:
  workflow_dispatch:
  schedule:
    - cron: "35 1 * * 1-5"
    - cron: "0 2 * * 1-5"
    - cron: "30 2 * * 1-5"
    - cron: "0 3 * * 1-5"
    - cron: "30 3 * * 1-5"
    - cron: "5 5 * * 1-5"
    - cron: "35 5 * * 1-5"
    - cron: "5 6 * * 1-5"
    - cron: "35 6 * * 1-5"
    - cron: "55 6 * * 1-5"

jobs:
  monitor:
    runs-on: ubuntu-latest
    timeout-minutes: 10

    permissions:
      contents: write

    env:
      PUSH_URL: ${{ secrets.PUSH_URL }}
      PUSH_SECRET: ${{ secrets.PUSH_SECRET }}

      TDX_RELEASE_URL: ${{ vars.TDX_RELEASE_URL }}
      TDX_SHA256: ${{ vars.TDX_SHA256 }}
      MAX_DAY_LAG: ${{ vars.MAX_DAY_LAG }}
      FORCE_RUN: ${{ vars.FORCE_RUN }}
      ONLY_CODES: ${{ vars.ONLY_CODES }}

      ALLOW_ONLINE_QUOTES: ${{ vars.ALLOW_ONLINE_QUOTES }}
      QUICK_SCAN_SECONDS: ${{ vars.QUICK_SCAN_SECONDS }}
      QUICK_LOCAL_BUDGET_SEC: ${{ vars.QUICK_LOCAL_BUDGET_SEC }}
      MAX_FINAL_CANDIDATES: ${{ vars.MAX_FINAL_CANDIDATES }}

    steps:
      - name: Checkout
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Install dependencies
        run: |
          python -m pip install --upgrade pip
          python -m pip install requests pandas numpy

      - name: Check dependencies
        run: |
          python -c "import requests, pandas, numpy; print('dependencies ok')"

      - name: Run monitor
        run: python monitor3.py

      - name: Commit signals and state
        if: success()
        run: |
          git config user.name "github-actions[bot]"
          git config user.email "41898282+github-actions[bot]@users.noreply.github.com"

          mkdir -p data
          git add data/signals.csv data/seen.json data/scan_cache.json data/meta_cache.json data/universe.json || true

          if git diff --cached --quiet; then
            echo "没有需要提交的状态变化"
          else
            git commit -m "update monitor signals and state"

            for attempt in 1 2 3; do
              echo "推送尝试：$attempt/3"
              if git push; then
                echo "推送成功"
                break
              fi
              git pull --rebase origin "${{ github.ref_name }}"
              sleep 5
            done
          fi
