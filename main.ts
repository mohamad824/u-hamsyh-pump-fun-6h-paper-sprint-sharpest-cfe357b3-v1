// Launch-clip tail hunter for the pump.fun replay (agent-fun/replay/v2).
//
// The harness opens with a hello, then streams one batch per slot; each
// batch is answered with a single reply whose orders are decided on that
// slot. Hello, batch, orders, slot: those four words are the whole game.
//
// Two slots of latency punish anyone who buys a pump after seeing it, so
// entries here are placed on the launch batch itself, before the move is
// observable, in a clip big enough for a runner to matter. There is no
// averaging down and no second clip: a launch either runs or it is cut.
// Losers are cut on a hard stop, a creator-sell alarm, or a short clock;
// winners are mostly sold into a +30% pop, with the remainder left to a
// trailing exit, because the rare coin that keeps running pays for the
// many that do not. Fully deterministic: no clock, no dice, no net.

const LAMPORTS = 1_000_000_000;
const CLIP = 0.025 * LAMPORTS; // one launch clip, never topped up
const SLOT_LIMIT = 5; // concurrent positions we are willing to hold
const EXPOSURE_CAP = 0.3 * LAMPORTS;
const CUT_AT = 0.88; // hard stop at -12% of cost
const ARM_AT = 1.4; // trailing exit arms once the mark is +40%
const GIVE_BACK = 0.8; // ...and fires 20% under the best mark
const HARVEST_AT = 1.3; // sell a slice into a +30% pop
const HARVEST_SHARE = 0.75;
const CLOCK_SLOTS = 500; // a launch that never ran is sold after ~3 min
const FINAL_SLOTS = 3000; // absolute holding cap
const QUIET_SLOTS = 300; // no trades for ~2 min and not winning: out
const BUY_TOLERANCE_BPS = 2500;
const SELL_TOLERANCE_BPS = 2500;

interface CurveState {
  mint: string;
  born: number | null;
  dev: string | null;
  realQuote: number;
  mark: number; // lamports per token unit
  devSold: boolean;
  lastTrade: number;
  done: boolean;
}

interface Holding {
  born: number;
  spent: number;
  best: number; // best mark/cost ratio seen
  harvested: boolean;
  leaving: boolean;
  sellInFlight: boolean;
}

const curves = new Map<string, CurveState>();
const holdings = new Map<string, Holding>();
const finished = new Set<string>();
const inFlight = new Map<string, { side: string; mint: string; amount: number }>();
let wallet = new Map<string, { units: number; cost: number }>();
let launchedNow: string[] = [];
let orderCap = 16;
let serial = 0;

function curve(mint: string, slot: number): CurveState {
  let found = curves.get(mint);
  if (found === undefined) {
    found = { mint, born: null, dev: null, realQuote: 0, mark: 0, devSold: false, lastTrade: slot, done: false };
    curves.set(mint, found);
  }
  return found;
}

function refresh(state: CurveState, virtualQuote: string, virtualToken: string, realQuote: string): void {
  state.realQuote = Number(realQuote);
  const tokens = Number(virtualToken);
  if (tokens > 0) state.mark = Number(virtualQuote) / tokens;
}

function ingest(batch: any): void {
  launchedNow = [];
  for (const fill of batch.fills ?? []) {
    const sent = inFlight.get(fill.client_id);
    if (sent === undefined) continue;
    inFlight.delete(fill.client_id);
    const held = holdings.get(sent.mint);
    if (held === undefined) continue;
    if (sent.side === "sell") held.sellInFlight = false;
    if (sent.side === "buy" && fill.status !== "filled") {
      held.spent = Math.max(0, held.spent - sent.amount);
      if (held.spent === 0 && !wallet.has(sent.mint)) holdings.delete(sent.mint);
    }
  }
  wallet = new Map();
  for (const row of batch.account?.positions ?? []) {
    const units = Number(row.token_amount);
    if (units > 0) wallet.set(row.mint, { units, cost: Number(row.cost_lamports) });
  }
  for (const mark of batch.marks ?? []) {
    refresh(curve(mark.mint, mark.slot), mark.virtual_quote_reserves, mark.virtual_token_reserves, mark.real_quote_reserves);
  }
  for (const event of batch.events ?? []) {
    const state = curve(event.mint, event.slot);
    if (event.event === "CreateEvent") {
      state.born = event.slot;
      state.dev = event.creator;
      state.lastTrade = event.slot;
      launchedNow.push(event.mint);
      refresh(state, event.virtual_quote_reserves, event.virtual_token_reserves, "0");
    } else if (event.event === "TradeEvent") {
      if (state.dev === null) state.dev = event.creator;
      refresh(state, event.virtual_quote_reserves, event.virtual_token_reserves, event.real_quote_reserves);
      state.lastTrade = event.slot;
      if (!event.is_buy && event.user === state.dev) state.devSold = true;
    } else if (event.event === "CompleteEvent") {
      state.done = true;
    }
  }
  // Retire holdings whose exit filled so their budget and slot recycle.
  for (const [mint, held] of holdings) {
    if (!held.leaving || wallet.has(mint)) continue;
    let pending = false;
    for (const sent of inFlight.values()) if (sent.mint === mint) pending = true;
    if (!pending) {
      holdings.delete(mint);
      finished.add(mint);
    }
  }
}

function committedSlots(): number {
  const mints = new Set<string>(wallet.keys());
  for (const sent of inFlight.values()) if (sent.side === "buy") mints.add(sent.mint);
  return mints.size;
}

function committedSpend(): number {
  let total = 0;
  for (const [mint, held] of holdings) {
    if (held.leaving && !wallet.has(mint)) continue;
    total += held.spent;
  }
  return total;
}

function act(slot: number): any[] {
  const orders: any[] = [];
  const push = (order: any): boolean => {
    if (orders.length >= orderCap) return false;
    serial += 1;
    order.client_id = "t" + serial;
    orders.push(order);
    inFlight.set(order.client_id, {
      side: order.side,
      mint: order.mint,
      amount: order.side === "buy" ? order.quote_lamports : order.token_amount,
    });
    return true;
  };

  // Exits before entries: a freed slot is worth more than a fresh launch.
  for (const [mint, row] of wallet) {
    const state = curves.get(mint);
    const held = holdings.get(mint);
    if (state === undefined || held === undefined || held.leaving || held.sellInFlight) continue;
    if (row.cost <= 0 || state.mark <= 0) continue;
    const ratio = (state.mark * row.units) / row.cost;
    if (ratio > held.best) held.best = ratio;
    const age = slot - held.born;
    const quiet = slot - state.lastTrade;
    const mustLeave =
      ratio <= CUT_AT ||
      (held.best >= ARM_AT && ratio <= held.best * GIVE_BACK) ||
      (state.devSold && ratio < 2.5) ||
      age >= FINAL_SLOTS ||
      (age >= CLOCK_SLOTS && held.best < ARM_AT) ||
      (quiet >= QUIET_SLOTS && ratio < 1.4);
    if (mustLeave) {
      const sent = push({
        side: "sell",
        mint,
        token_amount: String(Math.floor(row.units)),
        max_slippage_bps: SELL_TOLERANCE_BPS,
      });
      if (sent) {
        held.leaving = true;
        held.sellInFlight = true;
      }
    } else if (!held.harvested && ratio >= HARVEST_AT) {
      const slice = Math.floor(row.units * HARVEST_SHARE);
      if (slice > 0 && push({ side: "sell", mint, token_amount: String(slice), max_slippage_bps: 2000 })) {
        held.harvested = true;
        held.sellInFlight = true;
      }
    }
  }

  // Launch clips: least-pumped first when launches share a batch.
  const fresh: CurveState[] = [];
  const seenMint = new Set<string>();
  for (const mint of launchedNow) {
    if (seenMint.has(mint)) continue;
    seenMint.add(mint);
    const state = curves.get(mint);
    if (state !== undefined && !holdings.has(mint) && !finished.has(mint) && !state.done && !state.devSold) {
      fresh.push(state);
    }
  }
  fresh.sort((a, b) => a.realQuote - b.realQuote || (a.mint < b.mint ? -1 : 1));
  for (const state of fresh) {
    if (committedSlots() >= SLOT_LIMIT) break;
    if (committedSpend() + CLIP > EXPOSURE_CAP) break;
    const mint = state.mint;
    if (push({ side: "buy", mint, quote_lamports: String(CLIP), max_slippage_bps: BUY_TOLERANCE_BPS })) {
      holdings.set(mint, {
        born: slot,
        spent: CLIP,
        best: 1,
        harvested: false,
        leaving: false,
        sellInFlight: false,
      });
    }
  }
  return orders;
}

let pendingText = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string) => {
  pendingText += chunk;
  let newline = pendingText.indexOf("\n");
  while (newline >= 0) {
    const line = pendingText.slice(0, newline).trim();
    pendingText = pendingText.slice(newline + 1);
    newline = pendingText.indexOf("\n");
    if (line === "") continue;
    const message = JSON.parse(line);
    if (message.type === "hello") {
      orderCap = Number(message.caps?.max_orders_per_batch ?? 16);
    } else if (message.type === "batch") {
      ingest(message);
      const reply = { type: "reply", seq: message.seq, orders: act(Number(message.slot)) };
      process.stdout.write(JSON.stringify(reply) + "\n");
    } else if (message.type === "done") {
      process.exit(0);
    }
  }
});
