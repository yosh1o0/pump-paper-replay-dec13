// Pump.fun paper replay entry: dip-buying mean reversion on mature curves,
// with probe round trips for the distinct-coins guardrail. Paper only; the
// house replay simulates every fill. Strategy logic lives in strategy.ts; the
// wire shim is the kit SDK vendored unchanged at vendor/makefun-bot.ts.

import { runBot } from './vendor/makefun-bot.ts';
import { onBatch } from './strategy.ts';

await runBot({ onBatch });
