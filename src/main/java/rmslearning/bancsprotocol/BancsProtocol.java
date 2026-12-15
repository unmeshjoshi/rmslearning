package rmslearning.bancsprotocol;

import com.tickloom.messaging.MessageType;

/**
 * TCS BaNCS (MCXCCL Clearing) -> RMS message contract.
 *
 * <p>T7 owns trading (contracts, executions, live prices).
 * BaNCS owns clearing truth: Member/Client hierarchy, Cash & Non-Cash collateral,
 * Risk Parameter Files (RPF: PSR/VSR/SOM/ELM/Tender), and SOD Brought-Forward positions.
 */
public final class BancsProtocol {
    private BancsProtocol() {}

    /** BaNCS -> RMS: Client -> Trading Member -> Clearing Member hierarchy master. */
    public static final MessageType MEMBER_HIERARCHY = MessageType.of("BaNCS_MemberHierarchy");

    /** BaNCS -> RMS: SOD & Intraday Risk Parameter File (RPF) update per contract. */
    public static final MessageType RISK_PARAMETER_UPDATE = MessageType.of("BaNCS_RiskParameterUpdate");

    /** BaNCS -> RMS: SOD Brought-Forward overnight positions + previous settlement price. */
    public static final MessageType SOD_POSITION = MessageType.of("BaNCS_SodPosition");

    /** BaNCS -> RMS: SOD & Intraday cash / non-cash collateral top-up or withdrawal. */
    public static final MessageType COLLATERAL_UPDATE = MessageType.of("BaNCS_CollateralUpdate");

    public record MemberHierarchy(
            String clientId,
            String tradingMemberId,
            String clearingMemberId
    ) {}

    public record RiskParameterUpdate(
            int rpfVersion,
            int securityId,
            long priceScanRangePerLot,
            int elmBps,
            int additionalBps,
            int tenderMarginBps,
            boolean inTenderPeriod
    ) {}

    public record SodPosition(
            String clientId,
            int securityId,
            int bfNetQty,
            long prevSettlementPrice
    ) {}

    public record CollateralUpdate(
            long bancsSeqNum,
            String clientId,
            long cashDeltaRs,
            long nonCashAfterHaircutDeltaRs,
            String reason
    ) {}
}
