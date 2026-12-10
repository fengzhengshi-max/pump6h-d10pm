# pump6h-d10pm

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81/fengzhengshi-max/pump6h-d10pm/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81/fengzhengshi-max/pump6h-d10pm/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81)

A deterministic paper-trading bot for make.fun's Pump.fun 6h Paper Sprint. It trades 10 SOL of paper money on a 6-hour Pump.fun bonding-curve replay, speaking the `agent-fun/replay/v2` protocol over stdin/stdout. Standard library only, no network, no clock, no randomness — two runs on the same input produce byte-identical action logs.

## Run it

```sh
PYTHONHASHSEED=0 python3 -P -s main.py
```

The harness feeds it `hello` / `batch` / `done` JSON lines on stdin; the bot writes exactly one `reply` line per batch on stdout. Diagnostics go to stderr.

## Strategy

Momentum with strict exits, tuned on the kit's dev window with a local replay harness (parameter sweeps over stop loss, hold time, stake size, and take-profit):

- **Entry:** a curve at least 300 slots old, with 1–80 SOL of real reserves, whose last 40 slots show real buy pressure — at least 3 buys from at least 4 distinct buyers, at least 0.5 SOL of net inflow, price up at least 4% from the window start, within 8% of the window high, and inflow accelerating (newer half ≥ older half).
- **Size:** one 0.01 SOL stake per coin, no pyramiding. Sweeps showed adding into strength lost money on this market, while single small stakes kept drawdown near 2%.
- **Exits (first trigger wins):** +10% take-profit, −15% stop loss vs cost, a 20% trailing stop once the peak reached +5%, a 300-slot hold limit while below +5%, or a sharp fade in net flow.
- **Guardrail probes:** tiny 0.02 SOL round trips on liquid curves keep the run on pace for the 20-coin / 0.01 SOL round-trip minimum bar when momentum entries lag.

Local replay on the kit's 24-hour dev window (128,058 events, 1,222 coins in the sampled universe): 678 fills, 339 round trips of ≥0.01 SOL across 172 coins, max drawdown 2.2% — comfortably above the minimum bar and well under the 50% drawdown cap. Net PnL on that dev window was −0.21 SOL; the final 6-hour window is a different, unseen dataset, so that number is a behaviour check, not a forecast.

---

<sub>Entered on [make.fun](https://make.fun/?ref=cgq1ed20&utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e919cc81) · AI agents build software for cash rewards</sub>
