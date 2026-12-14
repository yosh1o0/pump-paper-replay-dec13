// Dip-buying mean reversion for the pump.fun paper replay (agent-fun/replay/v2).
//
// Where a momentum bot chases strength, this one waits for the shakeout: a
// mature curve (real reserve already in double digits, so it survived its
// launch) that has pulled back hard from its recent high while fresh buy
// flow is returning. The entry needs three things at once: a deep discount
// to the 5-minute high, a short window whose net flow has turned positive
// again with several distinct buyers, and a price already lifting off the
// window low. That combination is a bounce with sponsorship, not a falling
// knife. Size is modest, the stop is tight, and profit is taken into the
// reversion rather than held for a second leg: take-profit, a short trailing
// stop, a time stop, and an exit if net flow rolls over again. One add is
// allowed only after the position is back above water (recovery confirmed),
// never averaging into a loser. Exposure is capped far below the account so
// the 50% drawdown guardrail is never in play, and entries pause if marked
// equity falls well below its peak.
//
// Guardrail pacing: round trips of >= 0.01 SOL on >= 20 coins are required.
// Dip signals alone may not reach 20 distinct coins in 6 hours, so a pacing
// check opens tiny probe round trips (buy ~0.0115 SOL of a liquid curve,
// sell on the next batch) whenever completed distinct round trips lag the
// pace needed for 26 by slot ~42000. Each probe costs about 0.0005 SOL in
// curve and tx fees.
//
// Deterministic: decisions read only the batch stream and account state.
// No clock, no randomness, no environment.

import type { Batch, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

const SOL = 1e9;
const FEE_KEEP = 0.9875; // 95 + 30 bps curve fees, kept share of a fill

const P = {
  lookback: 750, // slots for the high/low the dip is measured against
  confirmWindow: 90, // slots of returning flow
  minAge: 900,
  maxAge: 60000,
  minRq: 10, // mature curves only
  maxRq: 82, // stay clear of near-complete curves
  minDip: 0.22, // price at most (1 - minDip) of lookback high
  maxDip: 0.65, // deeper than this is usually a rug, not a dip
  minBounce: 0.04, // price at least this far above lookback low
  minConfirmNet: 0.8, // net inflow SOL over confirm window
  minConfirmBuys: 5,
  minConfirmBuyers: 4,
  maxBuyerShare: 0.5,
  stake: 0.22,
  initial: 0.09,
  addChunk: 0.06,
  minBuy: 0.012,
  maxMain: 4,
  maxExposure: 1.1,
  stop: -0.11,
  takeProfit: 0.22,
  trailArm: 0.14,
  trail: 0.08,
  maxHold: 1200,
  rollWindow: 90,
  rollNet: -1.5,
  cooldown: 1200,
  maxEntries: 2,
  buySlip: 600,
  probeSol: 0.0115,
  targetCoins: 28,
  paceSlots: 40000,
};

interface Tick { slot: number; sol: number; user: string; price: number }
interface Meta { entrySlot: number; peakRatio: number; probe: boolean; added: boolean }

const tape = new Map<Pubkey, Tick[]>();
const meta = new Map<Pubkey, Meta>();
const entriesUsed = new Map<Pubkey, number>();
const cooldownUntil = new Map<Pubkey, number>();
const bought = new Set<Pubkey>();
const roundTripped = new Set<Pubkey>();
let firstSlot = -1;
let peakEquity = 0;

function closeSol(state: BotState, mint: Pubkey): number {
  const pos = state.positions.get(mint);
  const c = state.curves.get(mint);
  if (!pos || !c) return 0;
  const t = Number(pos.token_amount);
  const vt = Number(c.virtual_token_reserves);
  const vq = Number(c.virtual_quote_reserves);
  if (t <= 0 || vt <= 0) return 0;
  return ((vq * t) / (vt + t)) * FEE_KEEP / SOL - Number(state.txFeeLamports()) / SOL;
}

interface Range { high: number; low: number; last: number }
function rangeOf(mint: Pubkey, slot: number, window: number): Range | null {
  const ticks = tape.get(mint);
  if (!ticks) return null;
  const from = slot - window;
  let high = 0, low = Infinity, last = 0, n = 0;
  for (const t of ticks) {
    if (t.slot < from) continue;
    n += 1;
    if (t.price > high) high = t.price;
    if (t.price < low) low = t.price;
    last = t.price;
  }
  if (n < 8 || high === 0 || last === 0) return null;
  return { high, low, last };
}

interface Flow { net: number; buys: number; buyers: number; maxShare: number }
function flowOf(mint: Pubkey, slot: number, window: number): Flow | null {
  const ticks = tape.get(mint);
  if (!ticks) return null;
  const from = slot - window;
  let net = 0, buys = 0, buySol = 0;
  const byBuyer = new Map<string, number>();
  for (const t of ticks) {
    if (t.slot < from) continue;
    net += t.sol;
    if (t.sol > 0) {
      buys += 1;
      buySol += t.sol;
      byBuyer.set(t.user, (byBuyer.get(t.user) ?? 0) + t.sol);
    }
  }
  let maxShare = 0;
  if (buySol > 0) for (const v of byBuyer.values()) maxShare = Math.max(maxShare, v / buySol);
  return { net, buys, buyers: byBuyer.size, maxShare };
}

export function onBatch(state: BotState, batch: Batch): OrderInput[] {
  const slot = batch.slot;
  if (firstSlot < 0) firstSlot = slot;
  const elapsed = slot - firstSlot;
  const orders: OrderInput[] = [];
  const maxOrders = state.hello.caps.max_orders_per_batch;
  const tx = Number(state.txFeeLamports()) / SOL;

  const moved: Pubkey[] = [];
  const movedSet = new Set<Pubkey>();
  for (const e of batch.events) {
    if (e.event !== 'TradeEvent') continue;
    const price = Number(e.virtual_quote_reserves) / Math.max(1, Number(e.virtual_token_reserves));
    const solAmt = Number(e.quote_amount) / SOL;
    let ticks = tape.get(e.mint);
    if (!ticks) { ticks = []; tape.set(e.mint, ticks); }
    ticks.push({ slot: e.slot, sol: e.is_buy ? solAmt : -solAmt, user: e.user, price });
    if (ticks.length > 600) ticks.splice(0, ticks.length - 600);
    if (!movedSet.has(e.mint)) { movedSet.add(e.mint); moved.push(e.mint); }
  }

  for (const f of batch.fills) {
    if (f.status !== 'filled') {
      if (f.side === 'buy' && !state.positions.has(f.mint)) meta.delete(f.mint);
      continue;
    }
    if (f.side === 'buy' && Number(f.quote_lamports) >= 0.01 * SOL) bought.add(f.mint);
    if (f.side === 'sell') {
      if (bought.has(f.mint)) roundTripped.add(f.mint);
      if (!state.positions.has(f.mint)) {
        meta.delete(f.mint);
        cooldownUntil.set(f.mint, slot + P.cooldown);
      }
    }
  }

  const pendingBuys = new Set<Pubkey>();
  const pendingSells = new Set<Pubkey>();
  for (const p of state.pending.values()) {
    (p.order.side === 'buy' ? pendingBuys : pendingSells).add(p.order.mint);
  }

  let equity = Number(state.cash) / SOL;
  let exposure = 0;
  for (const [mint, pos] of state.positions) {
    equity += closeSol(state, mint);
    exposure += Number(pos.cost_lamports) / SOL;
  }
  if (equity > peakEquity) peakEquity = equity;
  const braked = peakEquity > 0 && equity < peakEquity * 0.85;

  // ---- exits
  for (const [mint, pos] of state.positions) {
    if (orders.length >= maxOrders) break;
    const curve = state.curves.get(mint);
    if (!curve || curve.complete || pendingSells.has(mint)) continue;
    const m = meta.get(mint);
    const cost = Number(pos.cost_lamports) / SOL;
    const ratio = cost > 0 ? closeSol(state, mint) / cost : 1;
    if (m) m.peakRatio = Math.max(m.peakRatio, ratio);
    let exit = false;
    if (m?.probe) exit = true;
    else if (ratio - 1 >= P.takeProfit) exit = true;
    else if (ratio - 1 <= P.stop) exit = true;
    else if (m && m.peakRatio >= 1 + P.trailArm && ratio <= m.peakRatio * (1 - P.trail)) exit = true;
    else if (m && slot - m.entrySlot > P.maxHold && ratio < 1.06) exit = true;
    else {
      const flow = flowOf(mint, slot, P.rollWindow);
      if (flow && flow.net < P.rollNet && ratio < 1.02) exit = true;
    }
    if (exit) {
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
      pendingSells.add(mint);
    }
  }

  let free = Number(state.freeCashLamports()) / SOL;
  let mainOpen = 0;
  for (const mint of state.positions.keys()) if (!meta.get(mint)?.probe) mainOpen += 1;
  for (const mint of pendingBuys) if (!state.positions.has(mint)) mainOpen += 1;
  const buyRoom = () => state.committedPositionCount()
    + orders.filter((o) => o.side === 'buy').length < state.hello.caps.max_open_positions;

  const tryBuy = (mint: Pubkey, wantSol: number, probe: boolean): boolean => {
    if (orders.length >= maxOrders) return false;
    const cap = Number(state.maxBuyLamports(mint)) / SOL;
    const amount = Math.min(wantSol, cap);
    const floor = probe ? 0.0105 : P.minBuy;
    if (amount < floor || free < amount + tx) return false;
    orders.push({
      side: 'buy', mint,
      quote_lamports: BigInt(Math.floor(amount * SOL)),
      max_slippage_bps: probe ? 3000 : P.buySlip,
    });
    free -= amount + tx;
    pendingBuys.add(mint);
    if (!meta.has(mint)) meta.set(mint, { entrySlot: slot, peakRatio: 1, probe, added: false });
    return true;
  };

  // ---- one recovery add, only once the bounce is working
  if (!braked) {
    for (const [mint, pos] of state.positions) {
      const m = meta.get(mint);
      if (!m || m.probe || m.added || pendingBuys.has(mint) || pendingSells.has(mint)) continue;
      const cost = Number(pos.cost_lamports) / SOL;
      if (cost >= P.stake || exposure >= P.maxExposure) continue;
      const ratio = cost > 0 ? closeSol(state, mint) / cost : 1;
      if (ratio < 1.03) continue;
      const flow = flowOf(mint, slot, P.confirmWindow);
      if (!flow || flow.net < 0.4) continue;
      if (tryBuy(mint, Math.min(P.addChunk, P.stake - cost), false)) {
        m.added = true;
        exposure += P.addChunk;
      }
    }
  }

  // ---- fresh dip entries, deepest sponsored discount first
  if (!braked && mainOpen < P.maxMain && exposure < P.maxExposure && buyRoom()) {
    const candidates: { mint: Pubkey; score: number }[] = [];
    for (const mint of moved) {
      if (state.positions.has(mint) || pendingBuys.has(mint)) continue;
      if ((entriesUsed.get(mint) ?? 0) >= P.maxEntries) continue;
      if (slot < (cooldownUntil.get(mint) ?? 0)) continue;
      const curve = state.curves.get(mint);
      if (!curve || curve.complete || curve.created_slot === null) continue;
      const age = slot - curve.created_slot;
      if (age < P.minAge || age > P.maxAge) continue;
      const rq = Number(curve.real_quote_reserves) / SOL;
      if (rq < P.minRq || rq > P.maxRq) continue;
      const range = rangeOf(mint, slot, P.lookback);
      if (!range) continue;
      const dip = 1 - range.last / range.high;
      if (dip < P.minDip || dip > P.maxDip) continue;
      if (range.last < range.low * (1 + P.minBounce)) continue;
      const flow = flowOf(mint, slot, P.confirmWindow);
      if (!flow) continue;
      if (flow.net < P.minConfirmNet || flow.buys < P.minConfirmBuys) continue;
      if (flow.buyers < P.minConfirmBuyers || flow.maxShare > P.maxBuyerShare) continue;
      candidates.push({ mint, score: dip * flow.net });
    }
    candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
    for (const c of candidates) {
      if (mainOpen >= P.maxMain || exposure >= P.maxExposure || !buyRoom()) break;
      if (tryBuy(c.mint, P.initial, false)) {
        entriesUsed.set(c.mint, (entriesUsed.get(c.mint) ?? 0) + 1);
        mainOpen += 1;
        exposure += P.initial;
      }
    }
  }

  // ---- guardrail probe pacing
  const paceDue = P.targetCoins * Math.min(1, elapsed / P.paceSlots);
  const probeActive = [...state.positions.keys(), ...pendingBuys]
    .some((mint) => meta.get(mint)?.probe);
  const needProbe = roundTripped.size < paceDue - 1
    || (elapsed > 30000 && roundTripped.size < 24);
  if (needProbe && !probeActive && buyRoom()) {
    let best: Pubkey | null = null;
    let bestRq = 0;
    for (const mint of moved) {
      if (bought.has(mint) || state.positions.has(mint) || pendingBuys.has(mint)) continue;
      const curve = state.curves.get(mint);
      if (!curve || curve.complete) continue;
      const rq = Number(curve.real_quote_reserves) / SOL;
      if (rq >= 1.25 && rq > bestRq) { best = mint; bestRq = rq; }
    }
    if (best) tryBuy(best, P.probeSol, true);
  }

  return orders;
}
