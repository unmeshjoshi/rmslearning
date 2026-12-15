# RMS Learning — MCX T7 (Release 15.0) + BaNCS + KRaft Kafka + SFTP + RMS on Tickloom

A deterministic simulation playground modeling a complete **Commodity Exchange & Clearing Risk Management System (MCX / MCXCCL)** inside a single `com.tickloom.testkit.Cluster` — zero background threads, zero flakiness, ~4s full run.

## Architecture & Message Contracts

```text
  t7-exchange (T7 15.0) ── RDI SecurityDefinition (35=d) ──────────────────► mcxccl-rms (RMS)
                        ── EDCI ExecutionReport (35=8, 150=F) ─────────────►   • 16-scenario MCX SPAN
                        ── EMDI MarketDataIncrementalRefresh (35=X) ───────►   • SEBI 50:50 collateral
                        ◄── ETI PartyActionRequest (35=DH, fenced) ─────────   • MTM (intraday gains capped)
                        ── ETI PartyActionReport (35=DI) ──────────────────►   • ACTIVE / RRM / STOP_TRADING

  bancs-clearing        ── Atomic SFTP (*.tmp -> sync -> rename -> syncDir) ► SimulatedFileSystem (SFTP)
  (TCS BaNCS)              • MCX_SOD_HIERARCHY_YYYYMMDD.csv                     ▲ RMS polls list(), parses
                           • Real MCX .spn RPF XML (SPAN 4.00)                  │ .spn ONCE into memory
                        ── Kafka Produce ──► [controller-1..3 + broker-1] ◄─────┘ RMS fetches HIGH_WATERMARK
                                             (kafkalite-kraft: bancs.collateral)
```

### 1. Deutsche Börse T7 Release 15.0 (`rmslearning.t7protocol.T7Release15Protocol`)
Reference: https://www.eurex.com/ex-en/support/initiatives/t7release15-0
- **No synchronous pre-trade RPC to RMS:** `T7ExchangeProcess` checks its own local cached `RiskMode` flag (`ACTIVE` / `RRM` / `STOP_TRADING`) before matching, streams post-trade `ExecutionReport (35=8, 150=F)` to RMS, and applies fenced `PartyActionRequest (35=DH)` commands asynchronously.

### 2. TCS BaNCS Clearing (`rmslearning.bancs.BancsProcess`)
- **Bulk SOD Masters & 6×/day RPF:** Uploaded atomically over Tickloom's `SimulatedFileSystem` (`SftpFileChannel.uploadAtomic`). `McxSpanRpfParser` parses real MCX `.spn` XML (see `src/test/resources/MCXRPF-20261214-GOLD-sample.spn`) once into `RmsProcess`'s internal 16-scenario state.
- **Intraday Real-Time Collateral:** Produced onto a real **KRaft Kafka** cluster (`kafkalite-kraft` included via Gradle composite build from `../ds-patterns-workshop`) on topic `bancs.collateral`.
- **Full Master Data Reference:** See [`docs/SOD-AND-INTRADAY-MASTERS.md`](docs/SOD-AND-INTRADAY-MASTERS.md) for all 8 SOD BaNCS masters, 4 intraday BaNCS streams, and the T7 vs. BaNCS ownership boundary.

## Test Suites
- **`McxFullTopologyEndToEndTest`** — Full 7-process deterministic trading day (3-node KRaft Controller + KRaft Broker + SFTP `SimulatedFileSystem` + T7 + BaNCS + RMS), proving real 16-scenario MCX `.spn` portfolio offset (`Rs 10,81,100 -> Rs 1,27,100`, 88.2% hedge benefit) and Kafka RTGS recovery from `STOP_TRADING` back to `ACTIVE`.
- **`T7RmsEndToEndTest`** — Focused 3-process tests for T7 local RRM enforcement, EMDI price-crash MTM escalation, and SEBI 50:50 Cash:Non-Cash collateral capping.

## Run Tests
Requires [`ds-patterns-workshop`](https://github.com/unmeshjoshi/ds-patterns-workshop) cloned as a sibling directory (`../ds-patterns-workshop`) and `tickloom` (`0.1.0-beta.4`) available in `mavenLocal()`.

```bash
./gradlew test
```

## Public Sources & Disclaimer
This is an educational simulation built solely from publicly available exchange and regulatory specifications:
- **Deutsche Börse Eurex T7 Release 15.0 Documentation:** https://www.eurex.com/ex-en/support/initiatives/t7release15-0
- **MCX / MCXCCL Public Risk Parameter Files (SPAN `.spn`):** https://www.mcxindia.com / https://www.mcxccl.com
- **SEBI Public Risk Management Circulars:** 50:50 Cash/Non-Cash collateral cap, Risk Reduction Mode (RRM), Extreme Loss Margin (ELM), and Tender Period margins.
- All trader, broker (`TM_ALPHA`, `TM_BETA`), and clearing bank (`CM_BANK_A`, `CM_BANK_B`) names in tests are fictional.
