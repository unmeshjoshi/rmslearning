package rmslearning.rms;

import rmslearning.bancsprotocol.BancsProtocol.RiskParameterUpdate;
import rmslearning.span.McxSpanRpfParser.SpanRiskArrayEntry;
import rmslearning.t7protocol.T7Release15Protocol.PutOrCall;
import rmslearning.t7protocol.T7Release15Protocol.RiskMode;
import rmslearning.t7protocol.T7Release15Protocol.SecurityDefinition;
import rmslearning.t7protocol.T7Release15Protocol.SecurityType;

import java.util.HashMap;
import java.util.Map;

/**
 * Pure, stateless MCX / SEBI portfolio risk calculator.
 *
 * <p>Separated from {@link RmsProcess} so all margin math (16-scenario SPAN netting,
 * SEBI 50:50 collateral cap, ELM/Additional/Tender overlays, capped intraday MTM,
 * and RRM/Stop-Trading thresholds) is easy to read, reason about, and unit-test
 * without any actor or messaging plumbing.
 */
public final class PortfolioRiskCalculator {

    public static final int RRM_THRESHOLD_PCT = 80;
    public static final int STOP_TRADING_THRESHOLD_PCT = 90;
    private static final int SPAN_SCENARIO_COUNT = 16;
    private static final long BPS_DENOMINATOR = 10_000L;

    private PortfolioRiskCalculator() {}

    /** SEBI 50:50 rule: usable non-cash collateral is capped at cash collateral. */
    public static long effectiveCollateral(long cashRs, long nonCashAfterHaircutRs) {
        return cashRs + Math.min(nonCashAfterHaircutRs, cashRs);
    }

    /** Maps collateral utilization % to the SEBI escalation ladder: ACTIVE -> RRM -> STOP_TRADING. */
    public static RiskMode determineRiskMode(int utilizationPct) {
        if (utilizationPct >= STOP_TRADING_THRESHOLD_PCT) {
            return RiskMode.STOP_TRADING;
        }
        if (utilizationPct >= RRM_THRESHOLD_PCT) {
            return RiskMode.RRM;
        }
        return RiskMode.ACTIVE;
    }

    public static int utilizationPercent(long exposureRs, long effectiveCollateralRs) {
        if (effectiveCollateralRs <= 0) {
            return 0;
        }
        return (int) ((exposureRs * 100L) / effectiveCollateralRs);
    }

    /**
     * Computes total risk exposure across a client's open positions:
     * {@code SPAN(16-scenario portfolio net OR fallback PSR) + ELM + Additional + Tender + MTM Loss}.
     */
    public static long computeExposure(
            Map<Integer, Integer> holdings,
            Map<Integer, Long> entryPrices,
            Map<Integer, SecurityDefinition> catalog,
            Map<Integer, Long> markPrices,
            Map<String, SpanRiskArrayEntry> spanRiskArraysByKey,
            Map<Integer, RiskParameterUpdate> rpfParams) {

        Map<String, long[]> commodityScenarios = new HashMap<>();
        long fallbackSpan = 0L;
        long overlaysAndMtm = 0L;

        for (Map.Entry<Integer, Integer> holding : holdings.entrySet()) {
            int qty = holding.getValue();
            if (qty == 0) continue;

            SecurityDefinition contract = catalog.get(holding.getKey());
            if (contract == null) continue;

            RiskParameterUpdate rpf = rpfParams.get(contract.securityId());
            SpanRiskArrayEntry spn = spanRiskArraysByKey.get(spanKeyFor(contract));

            if (spn != null) {
                accumulate16Scenarios(commodityScenarios, contract, spn, qty);
            } else {
                fallbackSpan += fallbackSpanCharge(contract, rpf, qty);
            }

            long markPx = markPrices.getOrDefault(contract.securityId(), contract.initialPrice());
            long entryPx = entryPrices.getOrDefault(contract.securityId(), contract.initialPrice());
            overlaysAndMtm += computeSebiOverlays(contract, rpf, markPx, qty);
            overlaysAndMtm += computeCappedMtmLoss(contract, entryPx, markPx, qty);
        }

        return sumWorstCommodityScenarios(commodityScenarios) + fallbackSpan + overlaysAndMtm;
    }

    public static String spanKeyFor(SecurityDefinition def) {
        String maturity = def.maturityDate().replace("-", "");
        if (def.securityType() == SecurityType.FUT) {
            return def.commodity() + ":FUT:" + maturity;
        }
        String optCode = (def.putOrCall() == PutOrCall.CALL) ? "C" : "P";
        return def.commodity() + ":OOF:" + maturity + ":" + optCode + ":" + def.strikePrice();
    }

    private static void accumulate16Scenarios(
            Map<String, long[]> commodityScenarios,
            SecurityDefinition contract,
            SpanRiskArrayEntry spn,
            int signedQty) {
        long[] scenarios = commodityScenarios.computeIfAbsent(
                contract.commodity(), ignored -> new long[SPAN_SCENARIO_COUNT]);
        long[] riskArray = spn.riskArray16();
        long multiplier = contract.contractMultiplier();
        for (int s = 0; s < SPAN_SCENARIO_COUNT; s++) {
            scenarios[s] += (long) signedQty * riskArray[s] * multiplier;
        }
    }

    private static long sumWorstCommodityScenarios(Map<String, long[]> commodityScenarios) {
        long total = 0L;
        for (long[] scenarios : commodityScenarios.values()) {
            long worstLoss = 0L;
            for (long loss : scenarios) {
                if (loss > worstLoss) {
                    worstLoss = loss;
                }
            }
            total += worstLoss;
        }
        return total;
    }

    private static long fallbackSpanCharge(SecurityDefinition contract, RiskParameterUpdate rpf, int qty) {
        long psrPerLot = (rpf != null) ? rpf.priceScanRangePerLot() : contract.priceScanRangePerLot();
        return Math.abs((long) qty) * psrPerLot;
    }

    private static long computeSebiOverlays(
            SecurityDefinition contract, RiskParameterUpdate rpf, long markPx, int qty) {
        if (rpf == null) return 0L;
        long notional = Math.abs((long) qty) * markPx * contract.contractMultiplier();
        long elm = applyBps(notional, rpf.elmBps());
        long additional = applyBps(notional, rpf.additionalBps());
        long tender = rpf.inTenderPeriod() ? applyBps(notional, rpf.tenderMarginBps()) : 0L;
        return elm + additional + tender;
    }

    /** SEBI rule: intraday MTM losses consume collateral immediately; intraday gains are capped at 0. */
    private static long computeCappedMtmLoss(
            SecurityDefinition contract, long entryPx, long markPx, int qty) {
        long pnl = (long) qty * (markPx - entryPx) * contract.contractMultiplier();
        return (pnl < 0) ? -pnl : 0L;
    }

    private static long applyBps(long amount, int bps) {
        return (amount * bps) / BPS_DENOMINATOR;
    }
}
