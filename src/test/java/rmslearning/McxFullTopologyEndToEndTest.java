package rmslearning;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import rmslearning.t7protocol.T7Release15Protocol.RiskMode;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;
import static rmslearning.McxTradingEnvironment.*;

/**
 * Full MCX / MCXCCL End-to-End Trading Day in ONE deterministic Tickloom Cluster.
 *
 * <h2>Topology (3 Tickloom Processes + Embedded Apache Kafka KRaft + Simulated SFTP)</h2>
 * <pre>
 *   ┌─────────────────────────┐          T7 Release 15.0 (FIX 5.0 SP2 / ETI)          ┌──────────────────────┐
 *   │   t7-exchange (T7)      │ ── SecurityDefinition (35=d) [RDI] ─────────────────► │                      │
 *   │                         │ ── ExecutionReport (35=8, 150=F) [EDCI Drop Copy] ──► │                      │
 *   │  Local RiskMode cache   │ ── MarketDataIncrementalRefresh (35=X) [EMDI] ──────► │   mcxccl-rms (RMS)   │
 *   │  (NO sync RMS RPC!)     │ ◄── PartyActionRequest (35=DH, fenced) ────────────── │                      │
 *   └─────────────────────────┘ ── PartyActionReport (35=DI) [Ack] ─────────────────► │  Internal in-memory  │
 *                                                                                      │  16-scenario SPAN    │
 *   ┌─────────────────────────┐          Atomic SFTP (Tickloom SimulatedFileSystem)    │  state (no file I/O  │
 *   │  bancs-clearing (BaNCS) │ ── *.tmp -> sync -> rename -> syncDirectory ────────► │  on live trade path) │
 *   │                         │    (MCX_SOD_HIERARCHY.csv + real MCXRPF .spn XML)     │                      │
 *   │                         │                                                        │                      │
 *   │                         │          Embedded Apache Kafka (KRaft)                 │                      │
 *   │                         │ ── KafkaProducer ──► [bancs.collateral] ◄── Consumer ─┘                      │
 *   └─────────────────────────┘                       (spring-kafka-test)
 * </pre>
 *
 * <h2>End-to-End Communication Sequence Verified by This Test</h2>
 * <ol>
 *   <li><b>Embedded Apache Kafka (KRaft) Bootstrap (Zero ZooKeeper):</b>
 *       {@link org.springframework.kafka.test.EmbeddedKafkaKraftBroker} starts a real Apache Kafka 3.8
 *       KRaft broker with topic {@code bancs.collateral}. {@code bancs-clearing} connects a real
 *       {@code KafkaProducer} and {@code mcxccl-rms} assigns a non-blocking {@code KafkaConsumer}.</li>
 *   <li><b>T7 → RMS Contract Master (RDI, FIX {@code 35=d}):</b>
 *       T7 lists {@code GOLD_FEB27_FUT} (id=101, expiry 2027-02-05, 1 kg = 100 × 10g) and
 *       {@code GOLD_DEC26_98500_CE} (id=102, Call strike ₹98,500 on underlying 101) and broadcasts
 *       {@code SecurityDefinition (35=d)} to RMS.</li>
 *   <li><b>BaNCS → SFTP → RMS (Atomic File Drop):</b>
 *       BaNCS uploads {@code MCX_SOD_HIERARCHY_20261214.csv} and the verbatim MCX SPAN 4.00 XML
 *       {@code MCXRPF-20261214-0053-01-I.spn} via {@code open(.tmp) -> write -> sync -> close -> rename -> syncDirectory}.
 *       RMS polls {@code sftpFs.list()} on each tick, ignores {@code *.tmp}, downloads finalized files,
 *       parses {@code .spn} <b>once</b> via {@link rmslearning.span.McxSpanRpfParser}, and stores the
 *       pre-computed 16-scenario {@code <ra>} risk arrays in internal memory.</li>
 *   <li><b>BaNCS → KRaft Kafka → RMS (SOD Collateral):</b>
 *       BaNCS sends {@code ProduceRequest} to {@code broker-1} on {@code bancs.collateral}
 *       (Ramesh: ₹12,00,000 cash; Meera: ₹50,00,000 cash). RMS polls {@code FetchRequest(HIGH_WATERMARK)}
 *       and credits effective collateral.</li>
 *   <li><b>T7 → RMS → T7 (Post-Trade Execution &amp; Async Enforcement — Zero Pre-Trade RMS Callout):</b>
 *       Ramesh buys 1 lot {@code GOLD_FEB27_FUT} @ ₹1,27,688. T7 checks only its local cached
 *       {@code RiskMode} (ACTIVE), matches immediately, and streams {@code ExecutionReport (35=8, 150=F)}
 *       to RMS. RMS evaluates the real MCX {@code .spn} 16-scenario array
 *       (worst loss = {@code 10,811 × 100 = ₹10,81,100}, {@code 90%} of ₹12L) and pushes a fenced
 *       {@code PartyActionRequest (35=DH, STOP_TRADING)} back to T7. T7 updates its local flag and
 *       replies with {@code PartyActionReport (35=DI)}.</li>
 *   <li><b>BaNCS → KRaft Kafka → RMS → T7 (Intraday RTGS Recovery):</b>
 *       Ramesh wires ₹5,00,000 via BaNCS → {@code ProduceRequest} to {@code bancs.collateral} →
 *       RMS fetches next Kafka offset (collateral ₹12L → ₹17L, utilization drops {@code 90% -> 63%}) →
 *       RMS pushes {@code PartyActionRequest (35=DH, ACTIVE)} to T7, lifting the trading halt.</li>
 *   <li><b>T7 → RMS (True 16-Scenario Portfolio Hedge Offset):</b>
 *       Ramesh sells 1 lot {@code GOLD_DEC26_98500_CE} (deep ITM Call, delta {@code 0.9969}) against
 *       his {@code +1} Future. Across all 16 real MCX {@code .spn} scenarios, {@code +FUT} and
 *       {@code -CALL} offset inside the same Combined Commodity ({@code GOLD}); worst net loss occurs
 *       in Scenario 15 ({@code +9,730 - 8,459 = 1,271 × 100 = ₹1,27,100}), an <b>88.2% real SPAN
 *       hedge benefit</b> (down from ₹10,81,100)!</li>
 * </ol>
 *
 * <p>Cluster/Kafka/SFTP setup lives in {@link McxTradingEnvironment} so the test body below stays
 * readable while preserving every step of the end-to-end message flow.
 */
class McxFullTopologyEndToEndTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("SFTP .spn RPF + KRaft Kafka RTGS Top-Up + Real 16-Scenario MCX SPAN Portfolio Hedge Offset")
    void fullTradingDayWithRealMcxSpnAndKafkaCollateralRecovery() throws Exception {
        try (McxTradingEnvironment mcx = McxTradingEnvironment.start(tempDir)) {

            // STEP 1 (T7 -> RMS via RDI 35=d):
            // T7 lists GOLD_FEB27_FUT (101) & GOLD_DEC26_98500_CE (102) and broadcasts SecurityDefinition to RMS.
            mcx.listGoldFutureAndCallOptionOnT7();

            // STEP 2 (BaNCS -> SFTP SimulatedFileSystem -> RMS):
            // BaNCS atomically drops SOD Hierarchy CSV + real MCX .spn XML (*.tmp -> sync -> rename -> syncDir).
            // RMS polls list(), ignores *.tmp, parses .spn ONCE via McxSpanRpfParser into internal 16-scenario arrays.
            mcx.publishSodMastersAndRealMcxSpnViaSftp();
            assertEquals("CM_BANK_A", mcx.rms().hierarchyOf("RAMESH").clearingMemberId());

            // STEP 3 (BaNCS -> KRaft Kafka "bancs.collateral" -> RMS):
            // BaNCS produces SOD cash collateral records to broker-1; RMS consumes them at HIGH_WATERMARK.
            mcx.depositCashViaKafka("RAMESH", 1_200_000L, "SOD_RTGS");
            mcx.depositCashViaKafka("MEERA", 5_000_000L, "SOD_RTGS");

            // STEP 4 (T7 -> RMS ExecutionReport 35=8 -> RMS -> T7 PartyActionRequest 35=DH -> T7 Ack 35=DI):
            // Ramesh buys 1 lot GOLD_FEB27_FUT @ Rs 1,27,688 (no sync pre-trade RMS RPC!).
            // Real MCX .spn worst-of-16 loss = 10,811 * 100 = Rs 10,81,100 (90% of Rs 12L -> STOP_TRADING pushed to T7).
            assertTrue(mcx.matchTradeOnT7("RAMESH", "MEERA", GOLD_FEB27_FUT_ID, 1, GOLD_FUT_PRICE));
            mcx.awaitRiskModeOnT7("RAMESH", RiskMode.STOP_TRADING);
            assertEquals(1_081_100L, mcx.rms().computeSpanAndMtmExposure("RAMESH"));

            // STEP 5 (BaNCS -> KRaft Kafka "bancs.collateral" -> RMS -> T7 PartyActionRequest 35=DH ACTIVE):
            // Ramesh wires Rs 5,00,000 intraday RTGS -> RMS fetches next Kafka offset (collateral 12L -> 17L, 63%)
            // -> RMS automatically pushes ACTIVE back to T7.
            mcx.depositCashViaKafka("RAMESH", 500_000L, "INTRADAY_RTGS_TOPUP");
            mcx.awaitRiskModeOnT7("RAMESH", RiskMode.ACTIVE);
            assertEquals(1_700_000L, mcx.rms().effectiveCollateralOf("RAMESH"));

            // STEP 6 (T7 -> RMS ExecutionReport 35=8 — True 16-Scenario MCX .spn Portfolio Hedge Offset):
            // Ramesh sells 1 lot GOLD_DEC26_98500_CE (deep ITM Call, delta 0.9969) against his +1 Future.
            // Across all 16 real MCX .spn scenarios, +FUT and -CALL offset -> worst net loss drops
            // from Rs 10,81,100 to Rs 1,27,100 (Scenario 15: (+9,730 - 8,459) * 100) — an 88.2% hedge benefit!
            assertTrue(mcx.matchTradeOnT7("MEERA", "RAMESH", GOLD_DEC26_98500_CE_ID, 1, GOLD_CALL_PREMIUM));
            mcx.awaitPositionInRms("RAMESH", GOLD_DEC26_98500_CE_ID, -1);

            assertEquals(127_100L, mcx.rms().computeSpanAndMtmExposure("RAMESH"),
                    "Scenario 15 net loss: (+9,730 FUT - 8,459 CALL) * 100 = Rs 1,27,100");
        }
    }
}
