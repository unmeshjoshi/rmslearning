package rmslearning.bancs;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tickloom.Process;
import com.tickloom.ProcessId;
import com.tickloom.ProcessParams;
import com.tickloom.fs.FileSystem;
import com.tickloom.future.TickCompletableFuture;
import com.tickloom.messaging.Message;
import com.tickloom.messaging.MessageType;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import rmslearning.bancsprotocol.BancsProtocol;
import rmslearning.bancsprotocol.BancsProtocol.*;
import rmslearning.sftp.SftpFileChannel;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Simulated Clearing House (TCS BaNCS) Process on Tickloom.
 *
 * <p>Supports all real production clearing transport modes:
 * <ul>
 *   <li><b>SFTP ({@link FileSystem}):</b> Atomic {@code *.tmp -> rename -> syncDirectory} drops for
 *       real SPAN {@code .spn} RPF XML files and SOD Master CSVs.</li>
 *   <li><b>Apache Kafka ({@link KafkaProducer}):</b> Real Kafka topic streaming ({@code bancs.collateral})
 *       for intraday RTGS cash/pledge top-ups.</li>
 *   <li><b>Direct MessageBus:</b> Lightweight direct RPCs for fast unit tests.</li>
 * </ul>
 */
public class BancsProcess extends Process {
    private static final Logger logger = LoggerFactory.getLogger(BancsProcess.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    private final ProcessId rmsProcessId;
    private final FileSystem sftpFs;
    private KafkaProducer<String, byte[]> kafkaProducer;
    private long nextBancsSeq = 1;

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
        return new HashMap<>();
    }

    // ==================== SFTP (Tickloom FileSystem) ====================

    /** Atomically uploads a SPAN {@code .spn} RPF XML file or SOD CSV onto the shared SFTP drop directory. */
    public TickCompletableFuture<Void> uploadSftpFile(String fileName, byte[] content) {
        if (sftpFs == null) {
            throw new IllegalStateException("BancsProcess was not configured with an SFTP FileSystem");
        }
        logger.info("[BaNCS] Uploading {} ({} bytes) atomically to SFTP...", fileName, content.length);
        return SftpFileChannel.uploadAtomic(sftpFs, fileName, content);
    }

    // ==================== APACHE KAFKA PRODUCER ====================

    public void connectKafkaProducer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        this.kafkaProducer = new KafkaProducer<>(props);
        logger.info("[BaNCS] Connected KafkaProducer to {}", bootstrapServers);
    }

    /** Produces a real-time CollateralUpdate JSON record onto an Apache Kafka topic. */
    public long produceCollateralToKafka(String topic, String clientId, long cashDeltaRs,
                                         long nonCashAfterHaircutDeltaRs, String reason) {
        if (kafkaProducer == null) {
            throw new IllegalStateException("KafkaProducer not connected; call connectKafkaProducer() first");
        }
        CollateralUpdate upd = new CollateralUpdate(
                nextBancsSeq++, clientId, cashDeltaRs, nonCashAfterHaircutDeltaRs, reason);
        try {
            byte[] value = JSON.writeValueAsBytes(upd);
            RecordMetadata meta = kafkaProducer.send(new ProducerRecord<>(topic, clientId, value)).get();
            logger.info("[BaNCS] Produced CollateralUpdate seq={} to Kafka {}[{}]@offset={}: client={} cash+={}",
                    upd.bancsSeqNum(), meta.topic(), meta.partition(), meta.offset(), clientId, cashDeltaRs);
            return meta.offset();
        } catch (Exception e) {
            throw new RuntimeException("Failed to produce CollateralUpdate to Kafka", e);
        }
    }

    public void closeKafka() {
        if (kafkaProducer != null) {
            kafkaProducer.close();
            kafkaProducer = null;
        }
    }

    // ==================== DIRECT MESSAGEBUS (Lightweight Mode) ====================

    public void registerHierarchy(String clientId, String tmId, String cmId) {
        sendToRms(BancsProtocol.MEMBER_HIERARCHY, new MemberHierarchy(clientId, tmId, cmId), "hier-" + clientId);
    }

    public void publishRiskParameters(int rpfVersion, int securityId, long psrPerLot,
                                      int elmBps, int addlBps, int tenderBps, boolean inTender) {
        RiskParameterUpdate rpf = new RiskParameterUpdate(
                rpfVersion, securityId, psrPerLot, elmBps, addlBps, tenderBps, inTender);
        sendToRms(BancsProtocol.RISK_PARAMETER_UPDATE, rpf, "rpf-v" + rpfVersion + "-" + securityId);
    }

    public void publishSodPosition(String clientId, int securityId, int bfNetQty, long prevSettlementPx) {
        sendToRms(BancsProtocol.SOD_POSITION,
                new SodPosition(clientId, securityId, bfNetQty, prevSettlementPx),
                "sod-" + clientId + "-" + securityId);
    }

    public void postCollateral(String clientId, long cashDeltaRs, long nonCashAfterHaircutDeltaRs, String reason) {
        CollateralUpdate upd = new CollateralUpdate(
                nextBancsSeq++, clientId, cashDeltaRs, nonCashAfterHaircutDeltaRs, reason);
        sendToRms(BancsProtocol.COLLATERAL_UPDATE, upd, "coll-" + upd.bancsSeqNum());
    }

    private void sendToRms(MessageType type, Object payload, String corrPrefix) {
        try {
            String corrId = idGen.generateCorrelationId(corrPrefix);
            messageBus.sendMessage(createMessage(rmsProcessId, corrId, payload, type));
        } catch (IOException e) {
            logger.error("[BaNCS] Failed to send {} to RMS", type, e);
        }
    }
}
