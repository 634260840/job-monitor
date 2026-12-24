name: monitor-all-cloud

on:
  workflow_dispatch:
  schedule:
    - cron: "*/10 * * * *"

jobs:
  monitor-all:
    runs-on: ubuntu-latest
    timeout-minutes: 60
    permissions:
      contents: write

    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Install dependencies
        run: pip install pandas numpy requests

      - name: Run monitor_all_cloud
        env:
          PUSH_TYPE: ${{ secrets.PUSH_TYPE }}
          PUSH_URL: ${{ secrets.PUSH_URL }}
          PUSH_SECRET: ${{ secrets.PUSH_SECRET }}

          TDX_RELEASE_URL: ${{ vars.TDX_RELEASE_URL }}
          TDX_SHA256: ${{ vars.TDX_SHA256 }}
          MAX_DAY_LAG: ${{ vars.MAX_DAY_LAG }}
          FORCE_RUN: ${{ vars.FORCE_RUN }}

        run: python monitor_all_cloud.py

      - name: Save seen ids all
        if: success()
        run: |
          git config user.name "job-bot"
          git config user.email "job-bot@users.noreply.github.com"
          git add seen_ids_all.json 信号记录.txt || true

          if git diff --cached --quiet; then
            echo "no changes"
          else
            git commit -m "update monitor all state"
            git push
          fi
