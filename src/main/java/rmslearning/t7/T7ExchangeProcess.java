package rmslearning.t7;

import com.tickloom.Process;
import com.tickloom.ProcessId;
import com.tickloom.ProcessParams;
import com.tickloom.messaging.Message;
import com.tickloom.messaging.MessageType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import rmslearning.t7protocol.T7Release15Protocol;
import rmslearning.t7protocol.T7Release15Protocol.*;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Simulated Deutsche Börse T7 (Release 15.0) Exchange Process on Tickloom.
 *
 * <p>Key real-world T7 properties modeled here:
 * <ol>
 *   <li>T7 NEVER makes synchronous pre-trade RPC calls to RMS before matching an order.</li>
 *   <li>Instead, T7 enforces its own local cached {@link RiskMode} flag per party (ACTIVE / RRM / STOP_TRADING).</li>
 *   <li>After matching a trade, T7 streams post-trade {@link ExecutionReport} (35=8, 150=F) asynchronously to RMS.</li>
 *   <li>RMS pushes {@link PartyActionRequest} (35=DH) back to T7 only when risk thresholds are crossed;
 *       T7 fences stale RMS commands using {@code fencingToken}.</li>
 * </ol>
 */
public class T7ExchangeProcess extends Process {
    private static final Logger logger = LoggerFactory.getLogger(T7ExchangeProcess.class);

    private final ProcessId rmsProcessId;
    private final Map<Integer, SecurityDefinition> catalog = new LinkedHashMap<>();
    private final Map<Integer, Long> liveLtp = new HashMap<>();
    private final Map<Integer, Integer> openInterest = new HashMap<>();
    private final Map<String, RiskMode> localRiskMode = new HashMap<>();
    private final Map<String, Map<Integer, Integer>> localPositions = new HashMap<>();

    private long nextDropCopySeq = 1;
    private long nextMdSeq = 1;
    private long nextTradeId = 1;
    private long highestFencingToken = 0;

    public T7ExchangeProcess(ProcessParams params, ProcessId rmsProcessId) {
        super(params);
        this.rmsProcessId = rmsProcessId;
    }

    @Override
    protected Map<MessageType, Handler> initialiseHandlers() {
        Map<MessageType, Handler> handlers = new HashMap<>();
        handlers.put(T7Release15Protocol.PARTY_ACTION_REQUEST, this::handlePartyActionRequest);
        return handlers;
    }

    /** Exchange Admin lists a standardized contract and broadcasts RDI SecurityDefinition (35=d) to RMS. */
    public void listContract(SecurityDefinition def) {
        if (def.securityType() == SecurityType.OPT && !catalog.containsKey(def.underlyingSecurityId())) {
            throw new IllegalArgumentException("Option underlying must be listed first: " + def.underlyingSecurityId());
        }
        catalog.put(def.securityId(), def);
        liveLtp.put(def.securityId(), def.initialPrice());
        openInterest.put(def.securityId(), 0);

        sendToRms(T7Release15Protocol.SECURITY_DEFINITION, def, "rdi-" + def.securityId());
        logger.info("[T7] Listed & broadcast RDI SecurityDefinition(35=d): {} (id={})", def.symbol(), def.securityId());
    }

    /**
     * Match a trade between buyer and seller on T7.
     * Pre-trade check is 100% LOCAL (checks T7's cached RiskMode — zero synchronous call to RMS).
     */
    public boolean matchTrade(String buyerClientId, String sellerClientId, String firmId,
                              int securityId, int qty, long price) {
        if (!catalog.containsKey(securityId)) {
            throw new IllegalArgumentException("Unknown securityId: " + securityId);
        }
        if (!isLocallyAllowed(buyerClientId, securityId, +qty)
                || !isLocallyAllowed(sellerClientId, securityId, -qty)) {
            logger.info("[T7] Order REJECTED locally (no RMS RPC!) buyer={}({}) seller={}({})",
                    buyerClientId, riskModeOf(buyerClientId), sellerClientId, riskModeOf(sellerClientId));
            return false;
        }

        // Update T7 local state
        liveLtp.put(securityId, price);
        openInterest.merge(securityId, qty, Integer::sum);
        updateLocalPos(buyerClientId, securityId, +qty);
        updateLocalPos(sellerClientId, securityId, -qty);

        String tradeId = "TRD-" + (nextTradeId++);
        long ts = clock.now();

        // Stream post-trade ExecutionReport (35=8, 150=F) for BOTH sides to RMS via EDCI/ETI Drop Copy
        ExecutionReport buyFill = new ExecutionReport(
                nextDropCopySeq++, tradeId + "-B", tradeId, "ORD-B-" + tradeId,
                securityId, ExecType.TRADE, OrdStatus.FILLED, Side.BUY,
                qty, price, buyerClientId, firmId, ts);

        ExecutionReport sellFill = new ExecutionReport(
                nextDropCopySeq++, tradeId + "-S", tradeId, "ORD-S-" + tradeId,
                securityId, ExecType.TRADE, OrdStatus.FILLED, Side.SELL,
                qty, price, sellerClientId, firmId, ts);

        sendToRms(T7Release15Protocol.EXECUTION_REPORT, buyFill, "exec-" + buyFill.msgSeqNum());
        sendToRms(T7Release15Protocol.EXECUTION_REPORT, sellFill, "exec-" + sellFill.msgSeqNum());

        logger.info("[T7] Matched {} qty={} @ {} (buyer={}, seller={}) -> streamed ExecutionReport(35=8, 150=F) to RMS",
                catalog.get(securityId).symbol(), qty, price, buyerClientId, sellerClientId);
        return true;
    }

    /** Publish a live market price tick (EMDI/EOBI 35=X) to RMS. */
    public void publishPriceTick(int securityId, long newPrice, int size) {
        liveLtp.put(securityId, newPrice);
        MarketDataIncrementalRefresh tick = new MarketDataIncrementalRefresh(
                nextMdSeq++, securityId, newPrice, size, clock.now());
        sendToRms(T7Release15Protocol.MARKET_DATA_INCREMENTAL_REFRESH, tick, "md-" + tick.msgSeqNum());
        logger.info("[T7] Published EMDI PriceTick(35=X): securityId={} newLtp={}", securityId, newPrice);
    }

    private void handlePartyActionRequest(Message message) {
        PartyActionRequest req = deserializePayload(message.payload(), PartyActionRequest.class);
        boolean accepted;
        if (req.fencingToken() < highestFencingToken) {
            accepted = false;
            logger.warn("[T7] REJECTED stale PartyActionRequest(35=DH) for {} (token {} < {})",
                    req.partyId(), req.fencingToken(), highestFencingToken);
        } else {
            highestFencingToken = req.fencingToken();
            localRiskMode.put(req.partyId(), req.riskMode());
            accepted = true;
            logger.info("[T7] Applied PartyActionRequest(35=DH): party={} -> {} (token={}, reason={})",
                    req.partyId(), req.riskMode(), req.fencingToken(), req.reason());
        }

        PartyActionReport ack = new PartyActionReport(
                req.partyId(), riskModeOf(req.partyId()), req.fencingToken(), accepted);
        Message resp = createResponseMessage(message, ack, T7Release15Protocol.PARTY_ACTION_REPORT);
        try {
            messageBus.sendMessage(resp);
        } catch (IOException e) {
            logger.error("[T7] Failed to send PartyActionReport", e);
        }
    }

    private boolean isLocallyAllowed(String clientId, int securityId, int signedQty) {
        RiskMode mode = riskModeOf(clientId);
        if (mode == RiskMode.ACTIVE) return true;
        if (mode == RiskMode.STOP_TRADING) return false;
        // RRM (Risk Reduction Mode): allow ONLY orders that reduce |netPosition|
        int currentPos = localPositions.getOrDefault(clientId, Map.of()).getOrDefault(securityId, 0);
        return Math.abs(currentPos + signedQty) < Math.abs(currentPos);
    }

    private void updateLocalPos(String clientId, int securityId, int delta) {
        localPositions.computeIfAbsent(clientId, k -> new HashMap<>())
                .merge(securityId, delta, Integer::sum);
    }

    private void sendToRms(MessageType type, Object payload, String corrPrefix) {
        try {
            String corrId = idGen.generateCorrelationId(corrPrefix);
            Message msg = createMessage(rmsProcessId, corrId, payload, type);
            messageBus.sendMessage(msg);
        } catch (IOException e) {
            logger.error("[T7] Failed to send {} to RMS", type, e);
        }
    }

    public RiskMode riskModeOf(String clientId) {
        return localRiskMode.getOrDefault(clientId, RiskMode.ACTIVE);
    }

    public int openInterestOf(int securityId) {
        return openInterest.getOrDefault(securityId, 0);
    }
}
