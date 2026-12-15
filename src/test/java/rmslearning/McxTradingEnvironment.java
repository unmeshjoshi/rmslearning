package rmslearning;

import com.tickloom.ProcessId;
import com.tickloom.fs.SimulatedFileSystem;
import com.tickloom.future.TickCompletableFuture;
import com.tickloom.testkit.Cluster;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import rmslearning.bancs.BancsProcess;
import rmslearning.rms.RmsProcess;
import rmslearning.t7.T7ExchangeProcess;
import rmslearning.t7protocol.T7Release15Protocol.*;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Standalone test harness encapsulating:
 * <ul>
 *   <li>Real <b>Embedded Apache Kafka (KRaft)</b> broker ({@link EmbeddedKafkaKraftBroker}) on topic {@code bancs.collateral}.</li>
 *   <li><b>Simulated SFTP FileSystem</b> (Tickloom {@link SimulatedFileSystem}) for atomic {@code .spn} RPF &amp; SOD CSV drops.</li>
 *   <li><b>3 Tickloom Processes:</b> {@code t7-exchange}, {@code bancs-clearing}, and {@code mcxccl-rms}.</li>
 * </ul>
 */
final class McxTradingEnvironment implements AutoCloseable {

    static final int GOLD_FEB27_FUT_ID = 101;
    static final int GOLD_DEC26_98500_CE_ID = 102;
    static final long GOLD_FUT_PRICE = 127_688L;
    static final long GOLD_CALL_PREMIUM = 29_078L;

    private static final ProcessId T7_ID = ProcessId.of("t7-exchange");
    private static final ProcessId BANCS_ID = ProcessId.of("bancs-clearing");
    private static final ProcessId RMS_ID = ProcessId.of("mcxccl-rms");
    private static final String COLLATERAL_TOPIC = "bancs.collateral";
    private static final int MAX_WAIT_TICKS = 500;

    private final EmbeddedKafkaKraftBroker embeddedKafka;
    private final SimulatedFileSystem sftpFs = new SimulatedFileSystem();
    private final Cluster cluster;
    private final T7ExchangeProcess t7;
    private final BancsProcess bancs;
    private final RmsProcess rms;

    private McxTradingEnvironment() throws Exception {
        this.embeddedKafka = new EmbeddedKafkaKraftBroker(1, 1, COLLATERAL_TOPIC);
        this.embeddedKafka.afterPropertiesSet();
        String bootstrapServers = embeddedKafka.getBrokersAsString();

        this.cluster = new Cluster()
                .withProcessIds(List.of(T7_ID, BANCS_ID, RMS_ID))
                .useSimulatedNetwork()
                .build((peerIds, params) -> {
                    if (params.id().equals(T7_ID)) return new T7ExchangeProcess(params, RMS_ID);
                    if (params.id().equals(BANCS_ID)) return new BancsProcess(params, RMS_ID, sftpFs);
                    return new RmsProcess(params, T7_ID, 1L, sftpFs);
                })
                .start();

        this.t7 = cluster.getNode(T7_ID);
        this.bancs = cluster.getNode(BANCS_ID);
        this.rms = cluster.getNode(RMS_ID);

        this.bancs.connectKafkaProducer(bootstrapServers);
        this.rms.subscribeKafkaCollateral(bootstrapServers, COLLATERAL_TOPIC);
    }

    static McxTradingEnvironment start(Path ignoredTempDir) throws Exception {
        return new McxTradingEnvironment();
    }

    // ==================== DOMAIN-INTENTION TEST ACTIONS ====================

    void listGoldFutureAndCallOptionOnT7() {
        t7.listContract(new SecurityDefinition(
                GOLD_FEB27_FUT_ID, "GOLD_FEB27_FUT", "GOLD", SecurityType.FUT, PutOrCall.NONE,
                0L, "2027-02-05", 100, 0, GOLD_FUT_PRICE, 0L));
        t7.listContract(new SecurityDefinition(
                GOLD_DEC26_98500_CE_ID, "GOLD_DEC26_98500_CE", "GOLD", SecurityType.OPT, PutOrCall.CALL,
                98_500L, "2026-12-31", 100, GOLD_FEB27_FUT_ID, GOLD_CALL_PREMIUM, 0L));
    }

    void publishSodMastersAndRealMcxSpnViaSftp() throws Exception {
        String hierarchyCsv = "clientId,tmId,cmId\nRAMESH,TM_ALPHA,CM_BANK_A\nMEERA,TM_BETA,CM_BANK_B\n";
        byte[] spnBytes = readClasspathResource("/MCXRPF-20261214-GOLD-sample.spn");

        TickCompletableFuture<Void> hierUpload = bancs.uploadSftpFile(
                "MCX_SOD_HIERARCHY_20261214.csv", hierarchyCsv.getBytes(StandardCharsets.UTF_8));
        TickCompletableFuture<Void> spnUpload = bancs.uploadSftpFile(
                "MCXRPF-20261214-0053-01-I.spn", spnBytes);

        await(() -> hierUpload.isCompleted() && spnUpload.isCompleted());
        await(() -> rms.catalogSize() == 2 && rms.spanRiskArrayCount() == 2 && rms.hierarchyOf("RAMESH") != null);
    }

    void depositCashViaKafka(String clientId, long amountRs, String reason) {
        long expectedCollateral = rms.effectiveCollateralOf(clientId) + amountRs;
        bancs.produceCollateralToKafka(COLLATERAL_TOPIC, clientId, amountRs, 0L, reason);
        awaitWithSmallSleep(() -> rms.effectiveCollateralOf(clientId) == expectedCollateral);
    }

    boolean matchTradeOnT7(String buyer, String seller, int securityId, int qty, long price) {
        return t7.matchTrade(buyer, seller, "TM_ALPHA", securityId, qty, price);
    }

    void awaitRiskModeOnT7(String clientId, RiskMode expectedMode) {
        await(() -> t7.riskModeOf(clientId) == expectedMode);
    }

    void awaitPositionInRms(String clientId, int securityId, int expectedNetQty) {
        await(() -> rms.netPositionOf(clientId, securityId) == expectedNetQty);
    }

    void await(BooleanSupplier condition) {
        for (int i = 0; i < MAX_WAIT_TICKS && !condition.getAsBoolean(); i++) {
            sftpFs.tick();
            cluster.tick();
        }
        assertTrue(condition.getAsBoolean(), "Condition did not become true within " + MAX_WAIT_TICKS + " ticks");
    }

    /** Real localhost Kafka socket delivery takes a few ms; brief yield between ticks avoids spinning CPU. */
    private void awaitWithSmallSleep(BooleanSupplier condition) {
        for (int i = 0; i < MAX_WAIT_TICKS && !condition.getAsBoolean(); i++) {
            sftpFs.tick();
            cluster.tick();
            if (!condition.getAsBoolean()) {
                try { Thread.sleep(10); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
            }
        }
        assertTrue(condition.getAsBoolean(), "Kafka condition did not become true within timeout");
    }

    T7ExchangeProcess t7() { return t7; }
    RmsProcess rms() { return rms; }

    private static byte[] readClasspathResource(String path) throws Exception {
        try (InputStream in = McxTradingEnvironment.class.getResourceAsStream(path)) {
            assertNotNull(in, "Missing classpath test resource: " + path);
            return in.readAllBytes();
        }
    }

    @Override
    public void close() {
        rms.closeKafka();
        bancs.closeKafka();
        cluster.close();
        embeddedKafka.destroy();
    }
}
