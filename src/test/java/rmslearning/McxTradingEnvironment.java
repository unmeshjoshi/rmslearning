package rmslearning;

import com.tickloom.ProcessId;
import com.tickloom.fs.SimulatedFileSystem;
import com.tickloom.future.TickCompletableFuture;
import com.tickloom.testkit.Cluster;
import kafkalite.common.Config;
import kafkalite.common.TopicAndPartition;
import kafkalitekraft.client.KRaftAdminClient;
import kafkalitekraft.controller.ControllerServer;
import kafkalitekraft.controller.messages.CreateTopicResponse;
import kafkalitekraft.server.KRaftBrokerServer;
import rmslearning.bancs.BancsProcess;
import rmslearning.rms.RmsProcess;
import rmslearning.t7.T7ExchangeProcess;
import rmslearning.t7protocol.T7Release15Protocol.*;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Self-contained deterministic test harness encapsulating the full 7-process MCX topology:
 * 3-node KRaft Kafka controller quorum + KRaft broker + SimulatedFileSystem SFTP + T7 + BaNCS + RMS.
 *
 * <p>Keeps infrastructure wiring out of test methods so tests read like a clean trading-day specification.
 */
final class McxTradingEnvironment implements AutoCloseable {

    static final int GOLD_FEB27_FUT_ID = 101;
    static final int GOLD_DEC26_98500_CE_ID = 102;
    static final long GOLD_FUT_PRICE = 127_688L;
    static final long GOLD_CALL_PREMIUM = 29_078L;

    private static final ProcessId CTRL_1 = ProcessId.of("controller-1");
    private static final ProcessId CTRL_2 = ProcessId.of("controller-2");
    private static final ProcessId CTRL_3 = ProcessId.of("controller-3");
    private static final ProcessId BROKER_1 = ProcessId.of("broker-1");
    private static final ProcessId T7_ID = ProcessId.of("t7-exchange");
    private static final ProcessId BANCS_ID = ProcessId.of("bancs-clearing");
    private static final ProcessId RMS_ID = ProcessId.of("mcxccl-rms");

    private static final List<ProcessId> CONTROLLERS = List.of(CTRL_1, CTRL_2, CTRL_3);
    private static final List<ProcessId> ALL_NODES = List.of(
            CTRL_1, CTRL_2, CTRL_3, BROKER_1, T7_ID, BANCS_ID, RMS_ID);
    private static final TopicAndPartition COLLATERAL_TOPIC = new TopicAndPartition("bancs.collateral", 0);
    private static final int MAX_WAIT_TICKS = 500;

    private final SimulatedFileSystem sftpFs = new SimulatedFileSystem();
    private final Cluster cluster;
    private final T7ExchangeProcess t7;
    private final BancsProcess bancs;
    private final RmsProcess rms;

    private McxTradingEnvironment(Path tempDir) throws Exception {
        this.cluster = new Cluster()
                .withProcessIds(ALL_NODES)
                .useSimulatedNetwork()
                .build((peerIds, params) -> createProcess(peerIds, params, tempDir))
                .start();

        this.t7 = cluster.getNode(T7_ID);
        this.bancs = cluster.getNode(BANCS_ID);
        this.rms = cluster.getNode(RMS_ID);

        bootstrapKraftKafkaAndCollateralTopic();
    }

    static McxTradingEnvironment start(Path tempDir) throws Exception {
        return new McxTradingEnvironment(tempDir);
    }

    private com.tickloom.Process createProcess(
            List<ProcessId> peerIds, com.tickloom.ProcessParams params, Path tempDir) {
        if (CONTROLLERS.contains(params.id())) {
            return new ControllerServer(peerIds, CONTROLLERS, params, tempDir.resolve(params.id().name()), 20, 40);
        }
        if (params.id().equals(BROKER_1)) {
            Config cfg = new Config(1, "localhost", 9091, "", List.of(tempDir.resolve("broker-1").toString()));
            return new KRaftBrokerServer(peerIds, CONTROLLERS, params, cfg);
        }
        if (params.id().equals(T7_ID)) {
            return new T7ExchangeProcess(params, RMS_ID);
        }
        if (params.id().equals(BANCS_ID)) {
            return new BancsProcess(params, RMS_ID, sftpFs);
        }
        return new RmsProcess(params, T7_ID, 1L, sftpFs);
    }

    private void bootstrapKraftKafkaAndCollateralTopic() throws Exception {
        cluster.tickUntil(cluster::areAllNodesInitialized);

        KRaftBrokerServer broker = cluster.getNode(BROKER_1);
        cluster.tickUntil(() -> findControllerLeader() != null && broker.aliveBrokerIds().equals(Set.of(1)));

        KRaftAdminClient admin = cluster.newClient(ProcessId.of("kafka-admin"), KRaftAdminClient::new);
        cluster.tickUntil(cluster::areAllNodesInitialized);
        CreateTopicResponse created = cluster.tickUntilComplete(
                admin.createTopic(findControllerLeader().id, COLLATERAL_TOPIC.topic(), 1, 1));
        assertTrue(created.success(), "CreateTopic failed: " + created.error());

        cluster.tickUntil(() -> broker.getLeaderFor(COLLATERAL_TOPIC) == 1);
        rms.subscribeKafkaCollateral(BROKER_1, COLLATERAL_TOPIC);
    }

    private ControllerServer findControllerLeader() {
        return CONTROLLERS.stream()
                .map(id -> cluster.<ControllerServer>getNode(id))
                .filter(ControllerServer::isLeader)
                .findFirst()
                .orElse(null);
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
        bancs.produceCollateralToKafka(BROKER_1, COLLATERAL_TOPIC, clientId, amountRs, 0L, reason);
        await(() -> rms.effectiveCollateralOf(clientId) == expectedCollateral);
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
        cluster.close();
    }
}
