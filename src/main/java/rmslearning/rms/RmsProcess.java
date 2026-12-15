package rmslearning.rms;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tickloom.Process;
import com.tickloom.ProcessId;
import com.tickloom.ProcessParams;
import com.tickloom.fs.FileSystem;
import com.tickloom.messaging.Message;
import com.tickloom.messaging.MessageType;
import kafkalite.api.FetchIsolation;
import kafkalite.api.FetchRequest;
import kafkalite.api.FetchResponse;
import kafkalite.common.TopicAndPartition;
import kafkalite.server.BrokerServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import rmslearning.bancsprotocol.BancsProtocol;
import rmslearning.bancsprotocol.BancsProtocol.*;
import rmslearning.sftp.SftpFileChannel;
import rmslearning.span.McxSpanRpfParser;
import rmslearning.span.McxSpanRpfParser.SpanRiskArrayEntry;
import rmslearning.t7protocol.T7Release15Protocol;
import rmslearning.t7protocol.T7Release15Protocol.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Clearing Corporation Risk Management System (RMS) actor on Tickloom.
 *
 * <p>Focuses solely on ingesting upstream truth (T7 feeds, SFTP drops, Kafka collateral)
 * and pushing fenced enforcement commands back to T7. All margin & threshold math is
 * delegated to {@link PortfolioRiskCalculator}.
 */
public class RmsProcess extends Process {
    private static final Logger logger = LoggerFactory.getLogger(RmsProcess.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long KAFKA_INITIAL_OFFSET = 1L;

    private final ProcessId t7ProcessId;
    private final long fencingToken;

    // SFTP poller state
    private final FileSystem sftpFs;
    private final Set<String> processedSftpFiles = new HashSet<>();
    private final Set<String> inFlightSftpFiles = new HashSet<>();
    private boolean sftpListInFlight = false;

    // Kafka consumer state (kafkalite-kraft)
    private ProcessId kafkaBrokerId;
    private TopicAndPartition collateralTopic;
    private long nextKafkaOffset = KAFKA_INITIAL_OFFSET;
    private boolean kafkaFetchInFlight = false;

    // Internal in-memory state (live trade/tick path never performs file I/O)
    private final Map<Integer, SecurityDefinition> catalog = new LinkedHashMap<>();
    private final Map<Integer, Long> markPrices = new HashMap<>();
    private final Map<String, SpanRiskArrayEntry> spanRiskArraysByKey = new HashMap<>();
    private final Map<String, MemberHierarchy> hierarchies = new HashMap<>();
    private final Map<Integer, RiskParameterUpdate> rpfParams = new HashMap<>();
    private final Map<String, Long> cashCollateral = new HashMap<>();
    private final Map<String, Long> nonCashCollateral = new HashMap<>();

    // Derived client risk state
    private final Map<String, Map<Integer, Integer>> netPositions = new HashMap<>();
    private final Map<String, Map<Integer, Long>> entryPrices = new HashMap<>();
    private final Map<String, RiskMode> clientRiskMode = new HashMap<>();

    private long lastT7ExecSeq = 0;
    private long lastBancsCollateralSeq = 0;
    private int partyActionAcksReceived = 0;

    public RmsProcess(ProcessParams params, ProcessId t7ProcessId, long fencingToken) {
        this(params, t7ProcessId, fencingToken, null);
    }

    public RmsProcess(ProcessParams params, ProcessId t7ProcessId, long fencingToken, FileSystem sftpFs) {
        super(params);
        this.t7ProcessId = t7ProcessId;
        this.fencingToken = fencingToken;
        this.sftpFs = sftpFs;
    }

    public void subscribeKafkaCollateral(ProcessId brokerId, TopicAndPartition topicPartition) {
        this.kafkaBrokerId = brokerId;
        this.collateralTopic = topicPartition;
        this.nextKafkaOffset = KAFKA_INITIAL_OFFSET;
        logger.info("[RMS] Subscribed to Kafka topic {} on broker {}", topicPartition, brokerId.name());
    }

    @Override
    protected Map<MessageType, Handler> initialiseHandlers() {
        Map<MessageType, Handler> handlers = new HashMap<>();
        handlers.put(T7Release15Protocol.SECURITY_DEFINITION, this::handleSecurityDefinition);
        handlers.put(T7Release15Protocol.EXECUTION_REPORT, this::handleExecutionReport);
        handlers.put(T7Release15Protocol.MARKET_DATA_INCREMENTAL_REFRESH, this::handleMarketDataTick);
        handlers.put(T7Release15Protocol.PARTY_ACTION_REPORT, this::handlePartyActionReport);
        handlers.put(BancsProtocol.MEMBER_HIERARCHY, this::handleMemberHierarchy);
        handlers.put(BancsProtocol.RISK_PARAMETER_UPDATE, this::handleRiskParameterUpdate);
        handlers.put(BancsProtocol.SOD_POSITION, this::handleSodPosition);
        handlers.put(BancsProtocol.COLLATERAL_UPDATE, this::handleCollateralUpdate);
        handlers.put(BrokerServer.FETCH_RESPONSE, this::handleKafkaFetchResponse);
        return handlers;
    }

    @Override
    protected void onTick() {
        pollSftpIfConfigured();
        pollKafkaIfSubscribed();
    }

    // ==================== SFTP INGESTION ====================

    private void pollSftpIfConfigured() {
        if (sftpFs == null || sftpListInFlight) return;
        sftpListInFlight = true;
        sftpFs.list().whenComplete((files, err) -> {
            sftpListInFlight = false;
            if (err != null || files == null) return;
            files.stream()
                    .filter(this::shouldDownloadSftpFile)
                    .forEach(this::downloadAndIngestSftpFile);
        });
    }

    private boolean shouldDownloadSftpFile(String name) {
        return !SftpFileChannel.isTemporaryFile(name)
                && !processedSftpFiles.contains(name)
                && !inFlightSftpFiles.contains(name);
    }

    private void downloadAndIngestSftpFile(String fileName) {
        inFlightSftpFiles.add(fileName);
        SftpFileChannel.download(sftpFs, fileName).whenComplete((bytes, err) -> {
            inFlightSftpFiles.remove(fileName);
            if (err != null || bytes == null) return;
            processedSftpFiles.add(fileName);
            ingestSftpFile(fileName, bytes);
        });
    }

    private void ingestSftpFile(String fileName, byte[] bytes) {
        if (fileName.endsWith(".spn")) {
            List<SpanRiskArrayEntry> entries = McxSpanRpfParser.parse(bytes);
            loadSpanRiskArrays(entries);
            logger.info("[RMS] Ingested SFTP RPF '{}': {} 16-scenario arrays loaded", fileName, entries.size());
        } else if (fileName.endsWith(".csv") && fileName.contains("HIERARCHY")) {
            int loaded = loadHierarchyCsv(new String(bytes, StandardCharsets.UTF_8));
            logger.info("[RMS] Ingested SFTP SOD Hierarchy '{}': {} clients loaded", fileName, loaded);
        }
    }

    public void loadSpanRiskArrays(List<SpanRiskArrayEntry> entries) {
        for (SpanRiskArrayEntry entry : entries) {
            spanRiskArraysByKey.put(entry.key(), entry);
        }
        reEvaluateAllClients();
    }

    private int loadHierarchyCsv(String csv) {
        int count = 0;
        for (String line : csv.split("\\R")) {
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("clientId")) continue;
            String[] cols = trimmed.split(",");
            if (cols.length >= 3) {
                registerClientHierarchy(new MemberHierarchy(cols[0].trim(), cols[1].trim(), cols[2].trim()));
                count++;
            }
        }
        return count;
    }

    // ==================== KAFKA INGESTION ====================

    private void pollKafkaIfSubscribed() {
        if (kafkaBrokerId == null || collateralTopic == null || kafkaFetchInFlight) return;
        kafkaFetchInFlight = true;
        try {
            FetchRequest req = new FetchRequest(collateralTopic, nextKafkaOffset, -1, FetchIsolation.HIGH_WATERMARK);
            String corrId = idGen.generateCorrelationId("kafka-fetch-" + nextKafkaOffset);
            messageBus.sendMessage(createMessage(kafkaBrokerId, corrId, req, BrokerServer.FETCH));
        } catch (IOException e) {
            kafkaFetchInFlight = false;
            logger.error("[RMS] Failed to send Kafka FetchRequest", e);
        }
    }

    private void handleKafkaFetchResponse(Message message) {
        kafkaFetchInFlight = false;
        FetchResponse resp = deserializePayload(message.payload(), FetchResponse.class);
        if (resp.messages() == null || resp.messages().isEmpty()) return;

        for (kafkalite.api.Message record : resp.messages()) {
            nextKafkaOffset++;
            try {
                applyCollateralUpdate(JSON.readValue(record.getValue(), CollateralUpdate.class));
            } catch (IOException e) {
                logger.error("[RMS] Failed to decode Kafka CollateralUpdate record", e);
            }
        }
    }

    // ==================== BaNCS & T7 EVENT HANDLERS ====================

    private void handleMemberHierarchy(Message message) {
        registerClientHierarchy(deserializePayload(message.payload(), MemberHierarchy.class));
    }

    private void registerClientHierarchy(MemberHierarchy hierarchy) {
        hierarchies.put(hierarchy.clientId(), hierarchy);
        clientRiskMode.putIfAbsent(hierarchy.clientId(), RiskMode.ACTIVE);
    }

    private void handleRiskParameterUpdate(Message message) {
        RiskParameterUpdate rpf = deserializePayload(message.payload(), RiskParameterUpdate.class);
        rpfParams.put(rpf.securityId(), rpf);
        reEvaluateHoldersOf(rpf.securityId());
    }

    private void handleSodPosition(Message message) {
        SodPosition sod = deserializePayload(message.payload(), SodPosition.class);
        bookPosition(sod.clientId(), sod.securityId(), sod.bfNetQty(), sod.prevSettlementPrice());
        evaluateClientRisk(sod.clientId());
    }

    private void handleCollateralUpdate(Message message) {
        applyCollateralUpdate(deserializePayload(message.payload(), CollateralUpdate.class));
    }

    private void applyCollateralUpdate(CollateralUpdate upd) {
        if (upd.bancsSeqNum() <= lastBancsCollateralSeq) return;
        lastBancsCollateralSeq = upd.bancsSeqNum();

        cashCollateral.merge(upd.clientId(), upd.cashDeltaRs(), Long::sum);
        nonCashCollateral.merge(upd.clientId(), upd.nonCashAfterHaircutDeltaRs(), Long::sum);
        clientRiskMode.putIfAbsent(upd.clientId(), RiskMode.ACTIVE);

        logger.info("[RMS] Applied Collateral seq={}: client={} effective(50:50)=Rs {}",
                upd.bancsSeqNum(), upd.clientId(), effectiveCollateralOf(upd.clientId()));
        evaluateClientRisk(upd.clientId());
    }

    private void handleSecurityDefinition(Message message) {
        SecurityDefinition def = deserializePayload(message.payload(), SecurityDefinition.class);
        catalog.put(def.securityId(), def);
        markPrices.put(def.securityId(), def.initialPrice());
        logger.info("[RMS] Loaded T7 RDI SecurityDefinition(35=d): {} (id={})", def.symbol(), def.securityId());
    }

    private void handleExecutionReport(Message message) {
        ExecutionReport exec = deserializePayload(message.payload(), ExecutionReport.class);
        if (exec.execType() != ExecType.TRADE || exec.msgSeqNum() <= lastT7ExecSeq) return;
        lastT7ExecSeq = exec.msgSeqNum();

        int signedQty = (exec.side() == Side.BUY) ? exec.lastQty() : -exec.lastQty();
        bookPosition(exec.clientId(), exec.securityId(), signedQty, exec.lastPx());
        markPrices.put(exec.securityId(), exec.lastPx());
        evaluateClientRisk(exec.clientId());
    }

    private void handleMarketDataTick(Message message) {
        MarketDataIncrementalRefresh tick = deserializePayload(message.payload(), MarketDataIncrementalRefresh.class);
        markPrices.put(tick.securityId(), tick.mdEntryPx());
        reEvaluateHoldersOf(tick.securityId());
    }

    private void handlePartyActionReport(Message message) {
        PartyActionReport ack = deserializePayload(message.payload(), PartyActionReport.class);
        if (ack.accepted()) {
            partyActionAcksReceived++;
        }
        logger.info("[RMS] Received T7 PartyActionReport(35=DI): party={} mode={} accepted={}",
                ack.partyId(), ack.appliedMode(), ack.accepted());
    }

    // ==================== RISK EVALUATION & ENFORCEMENT ====================

    private void bookPosition(String clientId, int securityId, int signedQty, long tradePrice) {
        netPositions.computeIfAbsent(clientId, ignored -> new HashMap<>())
                .merge(securityId, signedQty, Integer::sum);
        entryPrices.computeIfAbsent(clientId, ignored -> new HashMap<>())
                .put(securityId, tradePrice);
    }

    private void reEvaluateAllClients() {
        for (String clientId : netPositions.keySet()) {
            evaluateClientRisk(clientId);
        }
    }

    private void reEvaluateHoldersOf(int securityId) {
        for (Map.Entry<String, Map<Integer, Integer>> entry : netPositions.entrySet()) {
            if (entry.getValue().getOrDefault(securityId, 0) != 0) {
                evaluateClientRisk(entry.getKey());
            }
        }
    }

    private void evaluateClientRisk(String clientId) {
        long collateral = effectiveCollateralOf(clientId);
        if (collateral <= 0) return;

        long exposure = computeSpanAndMtmExposure(clientId);
        int utilizationPct = PortfolioRiskCalculator.utilizationPercent(exposure, collateral);
        RiskMode prev = riskModeOf(clientId);
        RiskMode next = PortfolioRiskCalculator.determineRiskMode(utilizationPct);

        logger.info("[RMS] Client={} exposure=Rs {} / effectiveCollateral=Rs {} ({}%) -> {}",
                clientId, exposure, collateral, utilizationPct, next);

        if (next != prev) {
            clientRiskMode.put(clientId, next);
            String reason = "Utilization " + utilizationPct + "% (" + prev + " -> " + next + ")";
            sendPartyAction(new PartyActionRequest(clientId, next, fencingToken, reason));
        }
    }

    private void sendPartyAction(PartyActionRequest cmd) {
        try {
            String corrId = idGen.generateCorrelationId("risk-" + cmd.partyId());
            messageBus.sendMessage(createMessage(t7ProcessId, corrId, cmd, T7Release15Protocol.PARTY_ACTION_REQUEST));
        } catch (IOException e) {
            logger.error("[RMS] Failed to send PartyActionRequest to T7", e);
        }
    }

    // ==================== READ-ONLY QUERIES ====================

    public long effectiveCollateralOf(String clientId) {
        return PortfolioRiskCalculator.effectiveCollateral(
                cashCollateral.getOrDefault(clientId, 0L),
                nonCashCollateral.getOrDefault(clientId, 0L));
    }

    public long computeSpanAndMtmExposure(String clientId) {
        return PortfolioRiskCalculator.computeExposure(
                netPositions.getOrDefault(clientId, Map.of()),
                entryPrices.getOrDefault(clientId, Map.of()),
                catalog, markPrices, spanRiskArraysByKey, rpfParams);
    }

    public int catalogSize() { return catalog.size(); }
    public int rpfCount() { return rpfParams.size(); }
    public int spanRiskArrayCount() { return spanRiskArraysByKey.size(); }
    public MemberHierarchy hierarchyOf(String clientId) { return hierarchies.get(clientId); }

    public int netPositionOf(String clientId, int securityId) {
        return netPositions.getOrDefault(clientId, Map.of()).getOrDefault(securityId, 0);
    }

    public RiskMode riskModeOf(String clientId) {
        return clientRiskMode.getOrDefault(clientId, RiskMode.ACTIVE);
    }

    public int partyActionAcksReceived() { return partyActionAcksReceived; }
}
