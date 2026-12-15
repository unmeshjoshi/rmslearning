package rmslearning.t7protocol;

import com.tickloom.messaging.MessageType;

/**
 * Deutsche Börse T7 Release 15.0 message contract between T7 Exchange and Clearing RMS.
 *
 * <p>Reference: https://www.eurex.com/ex-en/support/initiatives/t7release15-0
 * (FIX 5.0 SP2 semantics across RDI, ETI/EDCI Drop Copy, EMDI/EOBI, and ETI Risk Control).
 */
public final class T7Release15Protocol {
    private T7Release15Protocol() {}

    // ---- Tickloom MessageTypes mapped 1:1 to T7 Release 15.0 FIX 5.0 SP2 / ETI messages ----

    /** T7 RDI -> RMS: Contract Master / Intraday New Strike (FIX 35=d). */
    public static final MessageType SECURITY_DEFINITION = MessageType.of("T7_SecurityDefinition_35d");

    /** T7 ETI/EDCI Drop Copy -> RMS: Post-trade Executed Fill (FIX 35=8, 150=F). */
    public static final MessageType EXECUTION_REPORT = MessageType.of("T7_ExecutionReport_35_8");

    /** T7 EMDI/EOBI -> RMS: Live Mark / LTP Price Tick (FIX 35=X). */
    public static final MessageType MARKET_DATA_INCREMENTAL_REFRESH = MessageType.of("T7_MarketDataIncrementalRefresh_35X");

    /** RMS -> T7 ETI Risk Control: RRM / Stop Trading / Reinstate command (FIX 35=DH). */
    public static final MessageType PARTY_ACTION_REQUEST = MessageType.of("T7_PartyActionRequest_35DH");

    /** T7 -> RMS: Acknowledgement of Risk Control / Stop Trading command (FIX 35=DI). */
    public static final MessageType PARTY_ACTION_REPORT = MessageType.of("T7_PartyActionReport_35DI");

    // ---- Standard FIX / T7 enums ----

    public enum SecurityType { FUT, OPT, SPOT }
    public enum PutOrCall { NONE, PUT, CALL }
    public enum Side { BUY, SELL }
    public enum ExecType { NEW, TRADE, CANCELED }
    public enum OrdStatus { NEW, PARTIALLY_FILLED, FILLED, CANCELED }
    public enum RiskMode { ACTIVE, RRM, STOP_TRADING }

    /**
     * T7 RDI SecurityDefinition (FIX 35=d).
     * Tag mapping: 48=securityId, 55=symbol, 167=securityType, 201=putOrCall,
     * 202=strikePrice, 541=maturityDate, 231=contractMultiplier, 309=underlyingSecurityId.
     */
    public record SecurityDefinition(
            int securityId,
            String symbol,
            String commodity,
            SecurityType securityType,
            PutOrCall putOrCall,
            long strikePrice,
            String maturityDate,
            int contractMultiplier,
            int underlyingSecurityId,
            long initialPrice,
            long priceScanRangePerLot
    ) {}

    /**
     * T7 ETI / EDCI Drop Copy ExecutionReport (FIX 35=8, 150=F).
     * Tag mapping: 34=msgSeqNum, 17=execId, 1003=tradeId, 37=orderId, 48=securityId,
     * 150=execType, 39=ordStatus, 54=side, 32=lastQty, 31=lastPx,
     * 448(452=3)=clientId, 448(452=7)=enteringFirmId, 60=transactTimeNanos.
     */
    public record ExecutionReport(
            long msgSeqNum,
            String execId,
            String tradeId,
            String orderId,
            int securityId,
            ExecType execType,
            OrdStatus ordStatus,
            Side side,
            int lastQty,
            long lastPx,
            String clientId,
            String enteringFirmId,
            long transactTimeNanos
    ) {}

    /**
     * T7 EMDI / EOBI MarketDataIncrementalRefresh (FIX 35=X, 269=2 Trade/LTP).
     */
    public record MarketDataIncrementalRefresh(
            long msgSeqNum,
            int securityId,
            long mdEntryPx,
            int mdEntrySize,
            long transactTimeNanos
    ) {}

    /**
     * RMS -> T7 PartyActionRequest (FIX 35=DH / ETI StopTrading & Risk Control).
     * Carries monotonic fencingToken so T7 rejects stale commands from a deposed RMS leader.
     */
    public record PartyActionRequest(
            String partyId,
            RiskMode riskMode,
            long fencingToken,
            String reason
    ) {}

    /**
     * T7 -> RMS PartyActionReport (FIX 35=DI).
     */
    public record PartyActionReport(
            String partyId,
            RiskMode appliedMode,
            long fencingToken,
            boolean accepted
    ) {}
}
