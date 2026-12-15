# Start-of-Day (SOD) Masters & Intraday Feeds — BaNCS vs. T7

A reference guide to every master file and real-time event stream consumed by **MCXCCL RMS**, clearly split by **system of record** (**TCS BaNCS** for clearing truth vs. **Deutsche Börse T7 Release 15.0** for trading truth) and **transport** (**SFTP** vs. **Kafka/MQ** vs. **ETI/EMDI/RDI**).

---

## 1. TCS BaNCS → RMS: Start-of-Day (SOD) Masters *(SFTP Drop, ~07:30–08:30 AM)*

Uploaded atomically (`*.tmp -> sync -> rename -> syncDirectory`) to the SFTP drop directory (`SimulatedFileSystem` in `rmslearning`) before the 09:00 AM market open:

| # | BaNCS SOD Master | Typical File / Format | Key Fields | Purpose in RMS | Modeled in `rmslearning`? |
|---|---|---|---|---|---|
| **1** | **Member & Client Hierarchy Master** *(UCC Master)* | `MCX_SOD_HIERARCHY_YYYYMMDD.csv` | `clientId (UCC)`, `tradingMemberId (TM)`, `clearingMemberId (CM)`, `accountType` (Client/Prop/Custodial/FPI), `status` | Rolls up risk across `Client -> TM -> CM` and maps enforcement targets | Yes (`BancsProcess.uploadSftpFile`) |
| **2** | **Approved Collateral & Haircut Master** | `MCX_HAIRCUTS_YYYYMMDD.csv` | `assetType` (Cash, FD, BG, G-Sec, T-Bill, Gold, Approved Equity), `isin`, `haircutPct`, `valuationPrice`, `cashEquivalentFlag` | Computes post-haircut value and classifies Cash vs. Non-Cash for the **SEBI 50:50 rule** | Ready to add |
| **3** | **SOD Collateral & Allocation Snapshot** | `MCX_SOD_COLLATERAL_YYYYMMDD.csv` | `cmId`, `tmId`, `clientId`, `cashRs`, `nonCashAfterHaircutRs`, `cmAllocatedLimitRs` | Baseline collateral available at 09:00 AM open (SEBI client-level segregation) | Yes (`CollateralUpdate` via Kafka / direct) |
| **4** | **SOD Brought-Forward (BF) Positions & Prev Settlement Prices** | `MCX_SOD_POSITIONS_YYYYMMDD.csv` | `clientId`, `securityId`, `bfNetQty`, `prevSettlementPrice`, `isDeliveryMarked` | Overnight open positions carried from yesterday + baseline price for today's MTM | Yes (`BancsProtocol.SodPosition`) |
| **5** | **SEBI Margin & Surveillance Parameter Master** | `MCX_MARGIN_PARAMS_YYYYMMDD.csv` | `securityId`, `elmBps`, `additionalMarginBps`, `specialLongBps`, `specialShortBps`, `tenderMarginBps`, `inTenderPeriod` | Non-SPAN SEBI overlays & physical-delivery tender margin ramp-up (up to 25% cap) | Yes (`BancsProtocol.RiskParameterUpdate`) |
| **6** | **SEBI Position Limits (OI Caps) Master** | `MCX_OI_LIMITS_YYYYMMDD.csv` | `commodity`, `maxClientOi`, `maxTmOi`, `maxCmOi`, `mwpl`, `nearMonthLimit` | Prevents market cornering even with excess collateral | Ready to add |
| **7** | **Risk Parameter File (RPF — SPAN 1 `.spn` / SPAN 2)** | `MCXRPF-YYYYMMDD-HHMM-NN-I.spn` *(SPAN XML 4.00)* | 16-scenario `<ra>` risk arrays, `PSR`, `VSR`, `SOM`, `<intraTiers>` calendar spreads, `<interTiers>` IC credits *(+ SPAN 2 HVaR vectors)* | Core portfolio margining input — parsed **once** by `McxSpanRpfParser` into internal RMS memory; also refreshed **6×/day intraday** via SFTP | Yes (`McxSpanRpfParser` + `MCXRPF-20261214-GOLD-sample.spn`) |
| **8** | **Trading / Clearing Calendar & Expiry Master** | `MCX_CALENDAR_YYYYMMDD.csv` | `businessDate`, `holidayList`, `tenderStartDate`, `expiryDate`, `deliveryDate` | Drives **24/7 Business Date Rollover** and automatic Tender Period activation | Ready to add |

---

## 2. TCS BaNCS → RMS: Intraday Real-Time Feeds *(Kafka `kafkalite-kraft` / MQ)*

Streamed in milliseconds–seconds during live trading (`09:00 AM – 11:30/11:55 PM IST`):

| # | BaNCS Intraday Event | Kafka Topic (Example) | Trigger & Purpose |
|---|---|---|---|
| **9** | **Intraday Cash / RTGS / Pledge Top-Ups & Withdrawals** | `bancs.collateral` | Broker wires funds or pledges securities -> immediately updates `effectiveCollateral` and can lift `RRM` / `STOP_TRADING` back to `ACTIVE` |
| **10** | **Client Collateral Allocation / Re-Allocation** | `bancs.collateral.alloc` | CM/TM shifts free collateral between clients under SEBI client-level segregation |
| **11** | **Early Pay-In (EPI) / Vault Deposit Confirmation** | `bancs.epi` | Seller deposits physical metal/goods into MCXCCL vault -> drops delivery margin to ~0 |
| **12** | **Intraday RPF Refresh & Surveillance Overrides** | `bancs.surveillance` (+ SFTP `.spn`) | 6×/day intraday RPF reload, or Clearing Ops emergency `RRM` / `STOP_TRADING` / `Special Margin` override |

---

## 3. Deutsche Börse T7 (Release 15.0) → RMS: Trading Feeds *(For Comparison)*

T7 owns **only trading truth** — never collateral, hierarchy, or risk parameters:

| # | T7 Feed | T7 Interface / FIX 5.0 SP2 | Purpose |
|---|---|---|---|
| **1** | **Contract Master & Intraday New Strikes** | **RDI / RDF** (`SecurityDefinition 35=d`) | Lists active Futures & Options (`securityId`, `symbol`, `strike`, `maturity`, `lotSize`, `underlyingSecurityId`) |
| **2** | **Executed Trades (Post-Trade Drop Copy)** | **ETI / EDCI** (`ExecutionReport 35=8, 150=F`) | Updates client `netQty` & entry price post-trade (T7 never calls RMS synchronously pre-trade!) |
| **3** | **Live Market Prices (LTP)** | **EMDI / EOBI** (`MarketDataIncrementalRefresh 35=X`) | Updates live mark prices for intraday MTM & repricing |
| **4** | **Risk Enforcement Ack** *(RMS → T7 → RMS)* | **ETI Risk Control** (`PartyActionRequest 35=DH` / `PartyActionReport 35=DI`) | RMS pushes fenced `ACTIVE` / `RRM` / `STOP_TRADING` flags to T7's local pre-trade gate |
