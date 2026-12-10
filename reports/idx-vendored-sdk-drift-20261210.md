# Vendored SDK (a980519) vs SDK d6d6c1b — indexer decode differential (WIP)

Imported symbols (git grep '@percolatorct/sdk' src @ 9d8a905):

```
T AccountSpec	src/parsers/v22Events.ts
T DiscoveredMarket	src/services/MarketDiscovery.ts,src/services/StatsCollector.ts,src/v17/discovery.ts
T EngineState	src/services/StatsCollector.ts,src/v17/discovery.ts
T InsuranceFund	src/v17/discovery.ts
T LayoutTable	src/db/autoMarketFields.ts,src/layout/portfolio.ts,src/layout/resolve.ts
T MarketConfig	src/services/StatsCollector.ts,src/v17/discovery.ts
T MarketGeometry	src/layout/resolve.ts
T PortfolioLegV17	src/layout/portfolio.ts
T PortfolioV17	src/layout/portfolio.ts
T RiskParams	src/services/StatsCollector.ts,src/v17/discovery.ts
T SlabHeader	src/v17/discovery.ts
V ACCOUNTS_BOND_DEPOSIT_V22	src/parsers/v22Events.ts
V ACCOUNTS_BOND_EXECUTE_WITHDRAW_V22	src/parsers/v22Events.ts
V ACCOUNTS_BOND_REQUEST_WITHDRAW_V22	src/parsers/v22Events.ts
V ACCOUNTS_EVICT_PREFIX_V22	src/parsers/v22Events.ts
V ACCOUNTS_INIT_INSURANCE_UNITS_V22	src/parsers/v22Events.ts
V ACCOUNTS_INSURANCE_BACKSTOP_DRAW_V22	src/parsers/v22Events.ts
V ACCOUNTS_RESCUE_DEPOSIT_V22	src/parsers/v22Events.ts
V ACCOUNTS_SETTLE_HOLDING_RENT_V22	src/parsers/v22Events.ts
V ACCOUNTS_SWEEP_BAND_DUST_LEG_V22	src/parsers/v22Events.ts
V ACCOUNT_KIND	src/db/autoMarketFields.ts,src/layout/portfolio.ts,src/layout/resolve.ts
V BackstopMode	src/parsers/v22Events.ts
V IX_TAG	src/parsers/evictTrade.ts,src/parsers/liquidations.ts,src/parsers/percolatorTxParser.ts,src/parsers/v22Events.ts,src/parsers/v22FillEvents.ts,src/routes/webhook.ts,src/services/EventStreamService.ts,src/services/TradeIndexer.ts
V IX_TAG_P2B	src/parsers/v22FillEvents.ts
V IX_TAG_V22	src/parsers/evictTrade.ts,src/parsers/v22Events.ts,src/parsers/v22FillEvents.ts
V LAYOUTS_BY_VERSION	src/layout/resolve.ts
V LAYOUT_V21	src/db/autoMarketFields.ts,src/layout/portfolio.ts
V LAYOUT_V22	src/layout/portfolio.ts,src/parsers/v22FillEvents.ts
V LAYOUT_V22_VARIANT_B	src/layout/resolve.ts
V LAYOUT_V22_VARIANT_C	src/layout/resolve.ts
V MARKET_MODE_V18	src/layout/resolve.ts
V SAME_VERSION_MARKET_ROWS	src/layout/resolve.ts
V UnknownLayoutError	src/layout/resolve.ts
V V17_ASSET_ORACLE_PROFILE_LEN	src/layout/resolve.ts,src/services/StatsCollector.ts,src/v17/discovery.ts
V V17_HEADER_LEN	src/layout/resolve.ts,src/services/StatsCollector.ts,src/v17/discovery.ts
V V17_WRAPPER_CONFIG_LEN	src/layout/resolve.ts
V WRAPPER_ACCOUNT_MAGIC	src/layout/resolve.ts
V detectDexType	src/services/StatsCollector.ts
V detectSlabLayout	src/parsers/markPrice.ts,src/routes/webhook.ts,src/scripts/backfill-price-zero-trades.ts,src/services/TradeIndexer.ts
V discoverMarkets	src/services/MarketDiscovery.ts
V getMarketsByAddress	src/services/MarketDiscovery.ts
V isV17Account	src/services/MarketDiscovery.ts
V lotExpOfMarketV22	src/parsers/lotScale.ts
V parseAssetOracleProfileV17	src/layout/resolve.ts,src/services/StatsCollector.ts,src/v17/discovery.ts
V parseDexPool	src/services/StatsCollector.ts
V parseEngine	src/parsers/markPrice.ts,src/services/StatsCollector.ts
V parsePortfolioV17	src/layout/portfolio.ts
V parseWrapperConfigV17	src/layout/resolve.ts,src/services/StatsCollector.ts,src/v17/discovery.ts
V portfolioFilterForLayout	src/layout/portfolio.ts
V readWrapperHeader	src/layout/resolve.ts
V resolveLayout	src/db/autoMarketFields.ts,src/layout/resolve.ts
V resolveMarketGeometry	src/layout/marketVersions.ts,src/layout/resolve.ts,src/parsers/markPrice.ts
V resolvePortfolioLayout	src/layout/portfolio.ts
```
