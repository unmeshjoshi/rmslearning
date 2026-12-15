package rmslearning;

import com.tickloom.ProcessId;
import com.tickloom.testkit.Cluster;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import rmslearning.bancs.BancsProcess;
import rmslearning.rms.RmsProcess;
import rmslearning.t7.T7ExchangeProcess;
import rmslearning.t7protocol.T7Release15Protocol.*;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Focused 3-process Tickloom integration tests ({@code t7-exchange}, {@code bancs-clearing}, {@code mcxccl-rms})
 * verifying core T7 Release 15.0 ↔ RMS ↔ BaNCS interactions without KRaft Kafka overhead:
 * <ol>
 *   <li>Post-trade {@code ExecutionReport (35=8, 150=F)} triggering {@code PartyActionRequest (35=DH, RRM)},
 *       local T7 rejection of risk-increasing orders, and reinstatement after square-off.</li>
 *   <li>Live {@code MarketDataIncrementalRefresh (35=X)} price crash triggering SEBI-capped MTM loss
 *       and {@code STOP_TRADING}.</li>
 *   <li>SEBI 50:50 Cash-to-Non-Cash collateral cap and intraday RTGS top-up releasing RRM back to ACTIVE.</li>
 * </ol>
 */
class T7RmsEndToEndTest {

    private static final ProcessId T7_ID = ProcessId.of("t7-exchange");
    private static final ProcessId BANCS_ID = ProcessId.of("bancs-clearing");
    private static final ProcessId RMS_ID = ProcessId.of("mcxccl-rms");

    private Cluster cluster;
    private T7ExchangeProcess t7;
    private BancsProcess bancs;
    private RmsProcess rms;

    @BeforeEach
    void setUp() throws Exception {
        cluster = new Cluster()
                .withProcessIds(List.of(T7_ID, BANCS_ID, RMS_ID))
                .withRequestTimeoutTicks(10)
                .useSimulatedNetwork()
                .build((peerIds, params) -> {
                    if (params.id().equals(T7_ID)) {
                        return new T7ExchangeProcess(params, RMS_ID);
                    } else if (params.id().equals(BANCS_ID)) {
                        return new BancsProcess(params, RMS_ID);
                    } else {
                        return new RmsProcess(params, T7_ID, 1L);
                    }
                })
                .start();

        t7 = cluster.getNode(T7_ID);
        bancs = cluster.getNode(BANCS_ID);
        rms = cluster.getNode(RMS_ID);
    }

    @AfterEach
    void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Test
    void t7BroadcastsContractMasterAndEnforcesAsyncRrmAfterExecutedTrade() {
        // 1. T7 lists GOLD_JUN_FUT & GOLD_JUN_72000_CE -> RDI SecurityDefinition (35=d)
        SecurityDefinition goldFut = new SecurityDefinition(
                101, "GOLD_JUN_FUT", "GOLD", SecurityType.FUT, PutOrCall.NONE,
                0L, "2026-06-05", 100, 0, 72_000L, 420_000L);
        SecurityDefinition goldCall = new SecurityDefinition(
                102, "GOLD_JUN_72000_CE", "GOLD", SecurityType.OPT, PutOrCall.CALL,
                72_000L, "2026-05-27", 100, 101, 1_200L, 350_000L);

        t7.listContract(goldFut);
        t7.listContract(goldCall);

        // 2. BaNCS sends Member Hierarchy, RPF, and Cash Collateral
        bancs.registerHierarchy("RAMESH", "TM_ALPHA", "CM_BANK_A");
        bancs.registerHierarchy("MEERA", "TM_BETA", "CM_BANK_B");
        bancs.publishRiskParameters(1, 101, 420_000L, 0, 0, 0, false);
        bancs.postCollateral("RAMESH", 500_000L, 0L, "SOD_CASH");
        bancs.postCollateral("MEERA", 2_000_000L, 0L, "SOD_CASH");

        cluster.tickUntil(() -> rms.catalogSize() == 2 && rms.effectiveCollateralOf("RAMESH") == 500_000L);

        // 3. T7 matches Ramesh BUY 1 lot GOLD_JUN_FUT vs Meera SELL 1 lot @ Rs 72,000
        assertTrue(t7.matchTrade("RAMESH", "MEERA", "TM_ALPHA", 101, 1, 72_000L));
        assertEquals(1, t7.openInterestOf(101));

        // 4. RMS receives ExecutionReport -> 420k / 500k = 84% -> pushes RRM (35=DH) to T7
        cluster.tickUntil(() -> t7.riskModeOf("RAMESH") == RiskMode.RRM && rms.partyActionAcksReceived() == 1);

        assertEquals(1, rms.netPositionOf("RAMESH", 101));
        assertEquals(-1, rms.netPositionOf("MEERA", 101));
        assertEquals(RiskMode.RRM, t7.riskModeOf("RAMESH"));
        assertEquals(RiskMode.ACTIVE, t7.riskModeOf("MEERA"));

        // 5. Ramesh tries to BUY 1 MORE lot -> REJECTED locally by T7!
        assertFalse(t7.matchTrade("RAMESH", "MEERA", "TM_ALPHA", 101, 1, 72_000L));

        // 6. Ramesh SELLS 1 lot to square off (risk-reducing) -> ALLOWED by T7 -> reinstated to ACTIVE
        assertTrue(t7.matchTrade("MEERA", "RAMESH", "TM_ALPHA", 101, 1, 72_000L));
        cluster.tickUntil(() -> rms.netPositionOf("RAMESH", 101) == 0 && t7.riskModeOf("RAMESH") == RiskMode.ACTIVE);

        assertEquals(RiskMode.ACTIVE, t7.riskModeOf("RAMESH"));
    }

    @Test
    void marketPriceCrashTriggersStopTradingViaEmdiTick() {
        SecurityDefinition goldFut = new SecurityDefinition(
                101, "GOLD_JUN_FUT", "GOLD", SecurityType.FUT, PutOrCall.NONE,
                0L, "2026-06-05", 100, 0, 72_000L, 420_000L);
        t7.listContract(goldFut);
        bancs.publishRiskParameters(1, 101, 420_000L, 0, 0, 0, false);
        bancs.postCollateral("RAMESH", 600_000L, 0L, "SOD_CASH");
        bancs.postCollateral("MEERA", 2_000_000L, 0L, "SOD_CASH");
        cluster.tickUntil(() -> rms.catalogSize() == 1 && rms.effectiveCollateralOf("RAMESH") == 600_000L);

        // Ramesh buys 1 lot @ 72,000 -> 420k / 600k = 70% (ACTIVE)
        assertTrue(t7.matchTrade("RAMESH", "MEERA", "TM_ALPHA", 101, 1, 72_000L));
        cluster.tickUntil(() -> rms.netPositionOf("RAMESH", 101) == 1);
        assertEquals(RiskMode.ACTIVE, t7.riskModeOf("RAMESH"));

        // Gold drops Rs 1,500 (= Rs 1,50,000 MTM loss) -> 570k / 600k = 95% -> STOP_TRADING!
        t7.publishPriceTick(101, 70_500L, 5);
        cluster.tickUntil(() -> t7.riskModeOf("RAMESH") == RiskMode.STOP_TRADING);

        assertEquals(RiskMode.STOP_TRADING, t7.riskModeOf("RAMESH"));
        assertFalse(t7.matchTrade("RAMESH", "MEERA", "TM_ALPHA", 101, 1, 70_500L));
    }

    @Test
    void bancsSodMastersAndSebi5050CollateralTopUpReleasesRrm() {
        // 1. T7 lists GOLD_JUN_FUT (1 kg = Rs 72,00,000)
        t7.listContract(new SecurityDefinition(
                101, "GOLD_JUN_FUT", "GOLD", SecurityType.FUT, PutOrCall.NONE,
                0L, "2026-06-05", 100, 0, 72_000L, 0L));

        // 2. BaNCS sends Hierarchy + RPF (PSR=Rs 4,20,000 + 1% ELM=Rs 72,000) + Collateral (3L Cash + 4L Non-Cash)
        //    SEBI 50:50 rule caps usable Non-Cash at Cash -> effective collateral = 3L + min(4L, 3L) = Rs 6,00,000!
        bancs.registerHierarchy("RAMESH", "TM_ALPHA", "CM_BANK_A");
        bancs.publishRiskParameters(1, 101, 420_000L, 100 /* 1% ELM */, 0, 0, false);
        bancs.postCollateral("RAMESH", 300_000L, 400_000L, "SOD_CASH_AND_PLEDGE");
        bancs.postCollateral("MEERA", 2_000_000L, 0L, "SOD_CASH");

        cluster.tickUntil(() -> rms.catalogSize() == 1 && rms.rpfCount() == 1
                && rms.effectiveCollateralOf("RAMESH") == 600_000L);
        assertEquals("CM_BANK_A", rms.hierarchyOf("RAMESH").clearingMemberId());

        // 3. Ramesh buys 1 lot -> Exposure = 4,20,000 (SPAN) + 72,000 (1% ELM) = Rs 4,92,000
        //    4,92,000 / 6,00,000 = 82% (>= 80%) -> RMS pushes RRM to T7!
        assertTrue(t7.matchTrade("RAMESH", "MEERA", "TM_ALPHA", 101, 1, 72_000L));
        cluster.tickUntil(() -> t7.riskModeOf("RAMESH") == RiskMode.RRM);
        assertEquals(RiskMode.RRM, t7.riskModeOf("RAMESH"));

        // 4. Ramesh wires Rs 2,00,000 fresh cash via BaNCS RTGS!
        //    Cash is now 5L -> unlocks ALL 4L of pledged Non-Cash -> Effective Collateral jumps 6L -> 9L!
        //    Utilization drops 4,92,000 / 9,00,000 = 54% -> RMS automatically lifts RRM -> ACTIVE on T7!
        bancs.postCollateral("RAMESH", 200_000L, 0L, "INTRADAY_RTGS_TOPUP");
        cluster.tickUntil(() -> t7.riskModeOf("RAMESH") == RiskMode.ACTIVE);

        assertEquals(900_000L, rms.effectiveCollateralOf("RAMESH"));
        assertEquals(RiskMode.ACTIVE, t7.riskModeOf("RAMESH"));
    }
}
