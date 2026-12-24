name: monitor-all-cloud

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
  monitor-all:
    runs-on: ubuntu-latest
    timeout-minutes: 60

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

    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Install dependencies
        run: |
          python -m pip install --upgrade pip
          pip install requests pandas numpy

      - name: Run monitor
        run: python monitor_all_cloud.py

      - name: Commit signal state
        if: success()
        run: |
          git config user.name "github-actions[bot]"
          git config user.email "41898282+github-actions[bot]@users.noreply.github.com"

          git add seen_ids_all.json 信号记录.txt || true

          if git diff --cached --quiet; then
            echo "没有需要提交的状态变化"
          else
            git commit -m "update monitor signal state"
            git push
          fi
