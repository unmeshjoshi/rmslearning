package rmslearning.bancs;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tickloom.Process;
import com.tickloom.ProcessId;
import com.tickloom.ProcessParams;
import com.tickloom.fs.FileSystem;
import com.tickloom.future.TickCompletableFuture;
import com.tickloom.messaging.Message;
import com.tickloom.messaging.MessageType;
import kafkalite.api.ProduceRequest;
import kafkalite.api.ProduceResponse;
import kafkalite.common.TopicAndPartition;
import kafkalite.server.BrokerServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import rmslearning.bancsprotocol.BancsProtocol;
import rmslearning.bancsprotocol.BancsProtocol.*;
import rmslearning.sftp.SftpFileChannel;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Simulated TCS BaNCS (MCXCCL Clearing) Process on Tickloom.
 *
 * <p>Supports all real production clearing transport modes:
 * <ul>
 *   <li><b>SFTP ({@link FileSystem}):</b> Atomic {@code *.tmp -> rename -> syncDirectory} drops for
 *       real MCX {@code .spn} RPF XML files and SOD Master CSVs.</li>
 *   <li><b>Kafka ({@code kafkalite-kraft}):</b> {@link ProduceRequest} to {@code bancs.collateral}
 *       for real-time intraday RTGS cash/pledge top-ups.</li>
 *   <li><b>Direct MessageBus:</b> Lightweight direct RPCs for simpler unit tests.</li>
 * </ul>
 */
public class BancsProcess extends Process {
    private static final Logger logger = LoggerFactory.getLogger(BancsProcess.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    private final ProcessId rmsProcessId;
    private final FileSystem sftpFs; // nullable when SFTP is not used in a test
    private long nextBancsSeq = 1;
    private long lastKafkaProducedOffset = -1;

    public BancsProcess(ProcessParams params, ProcessId rmsProcessId) {
        this(params, rmsProcessId, null);
    }

    public BancsProcess(ProcessParams params, ProcessId rmsProcessId, FileSystem sftpFs) {
        super(params);
        this.rmsProcessId = rmsProcessId;
        this.sftpFs = sftpFs;
    }

    @Override
    protected Map<MessageType, Handler> initialiseHandlers() {
        Map<MessageType, Handler> handlers = new HashMap<>();
        handlers.put(BrokerServer.PRODUCE_RESPONSE, this::handleProduceResponse);
        return handlers;
    }

    // ==================== SFTP (Tickloom FileSystem) ====================

    /** Atomically uploads an MCX {@code .spn} RPF XML file or SOD CSV onto the shared SFTP drop directory. */
    public TickCompletableFuture<Void> uploadSftpFile(String fileName, byte[] content) {
        if (sftpFs == null) {
            throw new IllegalStateException("BancsProcess was not configured with an SFTP FileSystem");
        }
        logger.info("[BaNCS] Uploading {} ({} bytes) atomically to SFTP...", fileName, content.length);
        return SftpFileChannel.uploadAtomic(sftpFs, fileName, content);
    }

    // ==================== KAFKA (kafkalite-kraft) ====================

    /** Produces a real-time CollateralUpdate JSON record onto a kafkalite-kraft topic partition. */
    public void produceCollateralToKafka(ProcessId kafkaBrokerId, TopicAndPartition tp,
                                         String clientId, long cashDeltaRs,
                                         long nonCashAfterHaircutDeltaRs, String reason) {
        CollateralUpdate upd = new CollateralUpdate(
                nextBancsSeq++, clientId, cashDeltaRs, nonCashAfterHaircutDeltaRs, reason);
        try {
            byte[] key = clientId.getBytes(StandardCharsets.UTF_8);
            byte[] value = JSON.writeValueAsBytes(upd);
            ProduceRequest req = new ProduceRequest(tp, new kafkalite.api.Message(key, value));
            String corrId = idGen.generateCorrelationId("kafka-prod-" + upd.bancsSeqNum());
            Message msg = createMessage(kafkaBrokerId, corrId, req, BrokerServer.PRODUCE);
            messageBus.sendMessage(msg);
            logger.info("[BaNCS] Produced CollateralUpdate seq={} to Kafka {} (broker={}): client={} cash+={}",
                    upd.bancsSeqNum(), tp, kafkaBrokerId.name(), clientId, cashDeltaRs);
        } catch (IOException e) {
            logger.error("[BaNCS] Failed to produce CollateralUpdate to Kafka", e);
        }
    }

    private void handleProduceResponse(Message message) {
        ProduceResponse resp = deserializePayload(message.payload(), ProduceResponse.class);
        lastKafkaProducedOffset = resp.offset();
        logger.info("[BaNCS] Kafka ProduceResponse ACK: tp={} offset={}",
                resp.topicAndPartition(), resp.offset());
    }

    public long lastKafkaProducedOffset() {
        return lastKafkaProducedOffset;
    }

    // ==================== DIRECT MESSAGEBUS (Lightweight Mode) ====================

    public void registerHierarchy(String clientId, String tmId, String cmId) {
        MemberHierarchy msg = new MemberHierarchy(clientId, tmId, cmId);
        sendToRms(BancsProtocol.MEMBER_HIERARCHY, msg, "hier-" + clientId);
        logger.info("[BaNCS] Sent MemberHierarchy: {} -> {} -> {}", clientId, tmId, cmId);
    }

    public void publishRiskParameters(int rpfVersion, int securityId, long psrPerLot,
                                      int elmBps, int addlBps, int tenderBps, boolean inTender) {
        RiskParameterUpdate rpf = new RiskParameterUpdate(
                rpfVersion, securityId, psrPerLot, elmBps, addlBps, tenderBps, inTender);
        sendToRms(BancsProtocol.RISK_PARAMETER_UPDATE, rpf, "rpf-v" + rpfVersion + "-" + securityId);
        logger.info("[BaNCS] Published RPF v{}: securityId={} PSR={} ELM={}bps tender={}",
                rpfVersion, securityId, psrPerLot, elmBps, inTender);
    }

    public void publishSodPosition(String clientId, int securityId, int bfNetQty, long prevSettlementPx) {
        SodPosition pos = new SodPosition(clientId, securityId, bfNetQty, prevSettlementPx);
        sendToRms(BancsProtocol.SOD_POSITION, pos, "sod-" + clientId + "-" + securityId);
        logger.info("[BaNCS] Sent SOD BF Position: client={} sec={} qty={} prevSettle={}",
                clientId, securityId, bfNetQty, prevSettlementPx);
    }

    public void postCollateral(String clientId, long cashDeltaRs, long nonCashAfterHaircutDeltaRs, String reason) {
        CollateralUpdate upd = new CollateralUpdate(
                nextBancsSeq++, clientId, cashDeltaRs, nonCashAfterHaircutDeltaRs, reason);
        sendToRms(BancsProtocol.COLLATERAL_UPDATE, upd, "coll-" + upd.bancsSeqNum());
        logger.info("[BaNCS] Posted Collateral seq={}: client={} cash+={} nonCash+={} ({})",
                upd.bancsSeqNum(), clientId, cashDeltaRs, nonCashAfterHaircutDeltaRs, reason);
    }

    private void sendToRms(MessageType type, Object payload, String corrPrefix) {
        try {
            String corrId = idGen.generateCorrelationId(corrPrefix);
            Message msg = createMessage(rmsProcessId, corrId, payload, type);
            messageBus.sendMessage(msg);
        } catch (IOException e) {
            logger.error("[BaNCS] Failed to send {} to RMS", type, e);
        }
    }
}
