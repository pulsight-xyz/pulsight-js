import { arrayOf, mapOf, nullable, obj, oneOf, optional, type Decoded, type Spec } from './spec.ts';

const ledgerId = 'bigint';
const rawAmount = 'bigint';
const wide = 'bigint';
const address = 'string';
const slot = 'int';
const txIndex = 'int';

const money = obj({ sol: nullable('bigint'), usd: nullable('bigint') });

const attribution = oneOf('signer', 'rebound', 'custodial', 'balance_only');
const priceSource = oneOf('money', 'pool', 'stable', 'unpriced');

const hop = obj({ pool_id: ledgerId, mint_in_id: ledgerId, mint_out_id: ledgerId });

const costs = obj({
  payer: address,
  base_fee: money,
  priority_fee: money,
  tip: money,
  tip_service: 'string',
  dex_fee: money,
  cashback_on_top: money,
  platform_fee: money,
  platform: 'string',
  topup: money,
  rent_paid: money,
  rent_refunded: money,
});

const arb = obj({
  kind: oneOf('cycle', 'exotic_cycle', 'partial'),
  take_home: money,
  funding: money,
  gross: money,
  notional: money,
  priced: 'boolean',
  pools: 'int',
  program: optional(nullable(address)),
  compute_units: optional('int'),
});

const trade = obj({
  key: 'string',
  slot,
  tx_index: txIndex,
  ts_ms: 'int',
  signature: 'string',
  trader: address,
  attribution,
  mint: address,
  mint_id: ledgerId,
  decimals: 'int',
  kind: oneOf('buy', 'sell', 'wash', 'arb', 'convert'),
  qty: 'bigint',
  value: money,
  sol_usd: 'float',
  v_source: oneOf('money_leg', 'instant', 'carry'),
  price_source: priceSource,
  price_age_ms: 'int',
  counter_mint: nullable('string'),
  counter_mint_id: ledgerId,
  counter_amount: rawAmount,
  carry_from_mint: nullable('string'),
  carry_from_mint_id: ledgerId,
  primary_pool: nullable('string'),
  primary_pool_id: ledgerId,
  route: arrayOf(hop),
  costs: nullable(costs),
  is_arb: 'boolean',
  arb: nullable(arb),
  realized: nullable(money),
  cashback_accrued: money,
  fees: money,
  sol_post_lamports: rawAmount,
  wsol_post_lamports: rawAmount,
  flags: 'int',
});

const leg = obj({
  key: 'string',
  slot,
  tx_index: txIndex,
  ix_index: 'int',
  ts_ms: 'int',
  signature: 'string',
  pool: nullable('string'),
  pool_id: ledgerId,
  dex: 'string',
  trader: address,
  attribution,
  is_buy: 'boolean',
  mint: address,
  mint_id: ledgerId,
  quote_mint: nullable('string'),
  quote_mint_id: ledgerId,
  base_amount: rawAmount,
  quote_amount: rawAmount,
  base_reserve_pre: rawAmount,
  quote_reserve_pre: rawAmount,
  base_reserve_post: rawAmount,
  quote_reserve_post: rawAmount,
  price_quote: nullable('float'),
  price_sol: nullable('float'),
  price_usd: nullable('float'),
  price_source: priceSource,
  value: money,
  depth: money,
  venue_fee: rawAmount,
  venue_fee_mint_id: ledgerId,
  swap_fee_bps: 'int',
  flags: 'int',
});

const pnl = obj({
  key: 'string',
  slot,
  tx_index: txIndex,
  trader: address,
  mint: address,
  mint_id: ledgerId,
  version: wide,
  realized: money,
  basis_delta: money,
  carry_to_mint: nullable('string'),
  carry_to_mint_id: ledgerId,
  carry_basis: money,
  unknown_cost: 'boolean',
  oversold: 'boolean',
  without_buy: 'boolean',
});

const transfer = obj({
  key: 'string',
  slot,
  tx_index: txIndex,
  ordinal: 'int',
  ts_ms: 'int',
  signature: 'string',
  mint: address,
  mint_id: ledgerId,
  kind: oneOf('transfer', 'mint', 'burn'),
  from_owner: nullable('string'),
  to_owner: nullable('string'),
  from_account: nullable('string'),
  to_account: nullable('string'),
  amount: rawAmount,
  same_owner: 'boolean',
});

const liquidity = obj({
  key: 'string',
  slot,
  tx_index: txIndex,
  ix_index: 'int',
  ts_ms: 'int',
  signature: 'string',
  pool: address,
  pool_id: ledgerId,
  dex: 'string',
  mint: address,
  mint_id: ledgerId,
  quote_mint: nullable('string'),
  quote_mint_id: ledgerId,
  signer: address,
  op: oneOf('add', 'remove', 'burn'),
  base_amount: rawAmount,
  quote_amount: rawAmount,
  lp_mint: nullable('string'),
  lp_amount: rawAmount,
  value: money,
  flags: 'int',
});

const safety = obj({
  key: 'string',
  slot,
  tx_index: txIndex,
  ix_index: 'int',
  ts_ms: 'int',
  signature: 'string',
  mint: address,
  mint_id: ledgerId,
  kind: oneOf('burn', 'lp_burn', 'authority_change', 'freeze', 'thaw', 'mint'),
  authority_type: nullable(oneOf('mint', 'freeze', 'account_owner', 'close_account')),
  new_authority: nullable('string'),
  account: nullable('string'),
  amount: rawAmount,
  signer: nullable('string'),
});

const launchPhase = obj({
  mode: oneOf('open', 'price_target', 'time'),
  target_increase_bps: optional('int'),
  swap_point: optional('int'),
  add_liquidity_point: optional('int'),
  remove_liquidity_point: optional('int'),
});

const poolLaunch = obj({
  initial_sqrt_price: 'curve',
  activation_type: oneOf('slot', 'timestamp'),
  activation_point: 'int',
  phases: arrayOf(launchPhase),
  whitelisted_swap: nullable('string'),
  whitelisted_add_liquidity: nullable('string'),
  whitelisted_remove_liquidity: nullable('string'),
});

const poolCreated = obj({
  key: 'string',
  slot,
  tx_index: txIndex,
  ix_index: 'int',
  ts_ms: 'int',
  signature: 'string',
  mint: address,
  mint_id: ledgerId,
  decimals: 'int',
  token_program: nullable('string'),
  pool: address,
  pool_id: ledgerId,
  dex: 'string',
  quote_mint: nullable(address),
  quote_mint_id: nullable(ledgerId),
  initial_base: nullable(rawAmount),
  initial_quote: nullable(rawAmount),
  creator: nullable('string'),
  mint_created: 'boolean',
  pool_type: nullable(oneOf('static', 'dynamic', 'launch')),
  launch: nullable(poolLaunch),
});

const graduation = obj({
  key: 'string',
  slot,
  tx_index: txIndex,
  ix_index: 'int',
  ts_ms: 'int',
  signature: 'string',
  mint: address,
  mint_id: ledgerId,
  from_pool: nullable('string'),
  from_pool_id: ledgerId,
  from_dex: 'string',
  to_pool: address,
  to_pool_id: ledgerId,
  to_dex: 'string',
});

const curveFields = {
  key: 'string',
  slot,
  tx_index: txIndex,
  ix_index: 'int',
  ts_ms: 'int',
  signature: 'string',
  mint: address,
  mint_id: ledgerId,
  pool: address,
  pool_id: ledgerId,
  dex: oneOf('pumpfun_amm', 'raydium_launchpad', 'meteora_dbc', 'meteora_dlmm_pro'),
  config: nullable('string'),
  quote_mint: nullable(address),
  quote_mint_id: ledgerId,
  measure: oneOf('base_sold', 'quote_reserve', 'price_target'),
  done: nullable('curve'),
  target: nullable('curve'),
  progress_pct: nullable('float'),
  complete: 'boolean',
  quote_reserve: nullable(rawAmount),
  quote_reserve_value: nullable(money),
  target_value: nullable(money),
  target_increase_bps: nullable('int'),
  to_dex: nullable('string'),
} as const;

const curve = obj(curveFields);

const curveCross = obj({ ...curveFields, threshold_pct: 'int' });

const price = obj({
  slot,
  tx_index: txIndex,
  ix_index: 'int',
  ts_ms: 'int',
  mint: address,
  pool: address,
  dex: 'string',
  quote_mint: nullable('string'),
  basis: oneOf('reference', 'pool'),
  price_quote: nullable('float'),
  price_sol: nullable('float'),
  price_usd: nullable('float'),
});

const poolUpdate = obj({
  slot,
  tx_index: txIndex,
  ix_index: 'int',
  ts_ms: 'int',
  pool: address,
  dex: 'string',
  mint: address,
  quote_mint: nullable('string'),
  base_reserve: rawAmount,
  quote_reserve: rawAmount,
  depth: money,
  price_quote: nullable('float'),
  price_sol: nullable('float'),
  price_usd: nullable('float'),
  swap_fee_bps: 'int',
});

const tokenUpdate = obj({
  slot,
  tx_index: txIndex,
  ix_index: 'int',
  ts_ms: 'int',
  mint: address,
  pool: address,
  reference_pool: nullable('string'),
  price_sol: nullable('float'),
  price_usd: nullable('float'),
  market_cap_sol: nullable('float'),
  market_cap_usd: nullable('float'),
  liquidity_sol: nullable('float'),
  liquidity_usd: nullable('float'),
});

const candle = obj({
  mint: address,
  pool: nullable('string'),
  tf: 'string',
  quote: oneOf('native', 'sol', 'usd'),
  closed: 'boolean',
  time: 'int',
  open: 'float',
  high: 'float',
  low: 'float',
  close: 'float',
  buy_volume_sol: wide,
  sell_volume_sol: wide,
  volume_sol: wide,
  buy_volume_usd: wide,
  sell_volume_usd: wide,
  volume_usd: wide,
  base_reserve: rawAmount,
  quote_reserve: rawAmount,
  depth_sol: wide,
  depth_usd: wide,
  swap_count: 'int',
  slot,
  tx_index: nullable('int'),
});

const mintWindow = obj({
  volume_sol: optional(nullable(wide)),
  buy_volume_sol: optional(nullable(wide)),
  sell_volume_sol: optional(nullable(wide)),
  net_buy_sol: optional(nullable(wide)),
  price_change_pct: optional(nullable('float')),
  swap_count: optional(nullable('int')),
  pool_sol: optional(nullable(wide)),
  buy_swap_count: optional(nullable('int')),
  sell_swap_count: optional(nullable('int')),
  total_fees_sol: optional(nullable(wide)),
  volume_usd: optional(nullable(wide)),
  buy_volume_usd: optional(nullable(wide)),
  sell_volume_usd: optional(nullable(wide)),
  net_buy_usd: optional(nullable(wide)),
  pool_usd: optional(nullable(wide)),
  total_fees_usd: optional(nullable(wide)),
});

const mintLifetime = obj({
  swap_count: optional('int'),
  buy_swap_count: optional('int'),
  sell_swap_count: optional('int'),
  volume_sol: optional(wide),
  volume_usd: optional(wide),
  first_trade_ms: optional(nullable('int')),
  last_trade_ms: optional(nullable('int')),
});

const mintStats = obj({
  mint: address,
  as_of: 'string',
  stats: mapOf(mintWindow),
  total_fees_lifetime_sol: optional(nullable(wide)),
  total_fees_lifetime_usd: optional(nullable(wide)),
  total_tx_count_lifetime: optional(nullable('int')),
  lifetime: mintLifetime,
  slot,
  tx_index: nullable('int'),
});

const volumeFields = {
  volume_sol: wide,
  buy_volume_sol: wide,
  sell_volume_sol: wide,
  volume_usd: wide,
  buy_volume_usd: wide,
  sell_volume_usd: wide,
  swap_count: 'int',
} as const;

const volumeWindow = obj(volumeFields);

const poolWindow = obj({
  ...volumeFields,
  price_change_pct: optional(nullable('float')),
  depth_sol: optional(nullable(wide)),
  depth_usd: optional(nullable(wide)),
});

const poolStats = obj({
  pool: address,
  mint: address,
  quote_mint: nullable('string'),
  as_of: 'string',
  stats: mapOf(poolWindow),
  lifetime: volumeWindow,
  slot,
  tx_index: nullable('int'),
});

const volume = obj({
  mint: optional(nullable('string')),
  pool: optional(nullable('string')),
  as_of: 'string',
  windows: mapOf(volumeWindow),
  slot,
  tx_index: nullable('int'),
});

export const payloadSpecs = {
  trade,
  leg,
  pnl,
  transfer,
  liquidity,
  safety,
  pool_created: poolCreated,
  graduation,
  curve,
  curve_cross: curveCross,
  price,
  pool_update: poolUpdate,
  token_update: tokenUpdate,
  candle,
  mint_stats: mintStats,
  pool_stats: poolStats,
  volume,
} as const satisfies Record<string, Spec>;

export const schemaSpecs = {
  Money: money,
  Hop: hop,
  Costs: costs,
  Arb: arb,
  LaunchPhase: launchPhase,
  PoolLaunch: poolLaunch,
  MintWindowStats: mintWindow,
  VolumeWindow: volumeWindow,
  PoolWindowStats: poolWindow,
} as const satisfies Record<string, Spec>;

/** The event kinds this SDK decodes into typed payloads. */
export type Kind = keyof typeof payloadSpecs;

/** The payload type of each kind. */
export type PayloadOf<K extends Kind> = Decoded<(typeof payloadSpecs)[K]>;

/** A figure in lamports and in micro-USD; `null` where that currency is unpriced, never 0. */
export type Money = Decoded<typeof money>;
export type Hop = Decoded<typeof hop>;
export type Costs = Decoded<typeof costs>;
export type Arb = Decoded<typeof arb>;
export type Trade = PayloadOf<'trade'>;
export type Leg = PayloadOf<'leg'>;
export type Pnl = PayloadOf<'pnl'>;
export type Transfer = PayloadOf<'transfer'>;
export type Liquidity = PayloadOf<'liquidity'>;
export type Safety = PayloadOf<'safety'>;
export type PoolCreated = PayloadOf<'pool_created'>;
export type PoolLaunch = Decoded<typeof poolLaunch>;
export type LaunchPhase = Decoded<typeof launchPhase>;
export type Graduation = PayloadOf<'graduation'>;
export type Curve = PayloadOf<'curve'>;
export type CurveCross = PayloadOf<'curve_cross'>;
export type Price = PayloadOf<'price'>;
export type PoolUpdate = PayloadOf<'pool_update'>;
export type TokenUpdate = PayloadOf<'token_update'>;
export type Candle = PayloadOf<'candle'>;
export type MintStats = PayloadOf<'mint_stats'>;
export type MintWindow = Decoded<typeof mintWindow>;
export type MintLifetime = Decoded<typeof mintLifetime>;
export type PoolStats = PayloadOf<'pool_stats'>;
export type PoolWindow = Decoded<typeof poolWindow>;
export type Volume = PayloadOf<'volume'>;
export type VolumeWindow = Decoded<typeof volumeWindow>;

export function isKind(kind: string): kind is Kind {
  return Object.hasOwn(payloadSpecs, kind);
}
