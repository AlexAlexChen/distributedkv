package com.distributedkv.server;

import com.distributedkv.common.Result;
import com.distributedkv.common.Status;
import com.distributedkv.config.ClusterConfig;
import com.distributedkv.config.NodeConfig;
import com.distributedkv.config.RaftConfig;
import com.distributedkv.config.StorageConfig;
import com.distributedkv.network.client.RpcClient;
import com.distributedkv.network.protocol.KVMessage;
import com.distributedkv.network.protocol.Request;
import com.distributedkv.network.protocol.Response;
import com.distributedkv.network.server.RpcServer;
import com.distributedkv.raft.RaftGroupManager;
import com.distributedkv.storage.StorageManager;
import com.distributedkv.storage.mvcc.TransactionManager;
import com.distributedkv.storage.sharding.DataMigrator;
import com.distributedkv.storage.sharding.ShardManager;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * KVServer represents a node in the distributed key-value store cluster.
 * It handles client requests, manages Raft groups, and coordinates with the cluster.
 *
 * Wiring note: the managers' actual constructors differ from what this class
 * originally assumed, so they are constructed here with their real signatures.
 * RaftGroupManager.initialize() creates the shards/groups for this node;
 * ClusterManager and NodeManager are constructed (for status/admin access)
 * but not started, because their start() methods would duplicate shard/group
 * creation and RPC-server startup.
 */
public class KVServer {
    private static final Logger logger = Logger.getLogger(KVServer.class.getName());

    private final String nodeId;
    private final NodeConfig nodeConfig;
    private final ClusterConfig clusterConfig;
    private final RaftConfig raftConfig;
    private final StorageConfig storageConfig;

    private final RpcServer rpcServer;
    private final ClusterManager clusterManager;
    private final NodeManager nodeManager;
    private final RaftGroupManager raftGroupManager;
    private final StorageManager storageManager;
    private final ShardManager shardManager;

    private volatile boolean running;

    public KVServer(String nodeId, NodeConfig nodeConfig, ClusterConfig clusterConfig,
                   RaftConfig raftConfig, StorageConfig storageConfig) {
        this.nodeId = nodeId;
        this.nodeConfig = nodeConfig;
        this.clusterConfig = clusterConfig;
        this.raftConfig = raftConfig;
        this.storageConfig = storageConfig;

        this.storageManager = new StorageManager(storageConfig);
        RpcClient rpcClient = new RpcClient(nodeConfig.getHost(), nodeConfig.getPort());
        DataMigrator dataMigrator = new DataMigrator(clusterConfig, rpcClient);
        this.shardManager = new ShardManager(clusterConfig, dataMigrator);
        this.rpcServer = new RpcServer(nodeConfig.getHost(), nodeConfig.getPort());
        this.raftGroupManager = new RaftGroupManager(nodeConfig, clusterConfig, raftConfig,
                storageConfig, rpcClient, rpcServer, storageManager, shardManager);
        this.nodeManager = new NodeManager(nodeConfig, raftConfig, storageConfig,
                rpcServer, storageManager, new TransactionManager());
        this.clusterManager = new ClusterManager(clusterConfig, nodeManager,
                raftGroupManager, shardManager, dataMigrator);
        this.running = false;
    }

    public void start() {
        if (running) {
            return;
        }
        logger.info("Starting KV server with ID: " + nodeId);
        try {
            Result<Void> init = raftGroupManager.initialize();
            if (!init.isSuccess()) {
                throw new IllegalStateException("Raft group initialization failed: "
                        + init.getMessage());
            }
            Result<Void> started = raftGroupManager.start();
            if (!started.isSuccess()) {
                throw new IllegalStateException("Raft group start failed: "
                        + started.getMessage());
            }
            rpcServer.registerHandler(Request.Type.KV, this::handleRequest);
            rpcServer.registerHandler(Request.Type.KV_REQUEST, this::handleRequest);
            Result<Void> rpc = rpcServer.start();
            if (!rpc.isSuccess()) {
                throw new IllegalStateException("RPC server start failed: " + rpc.getMessage());
            }
            running = true;
            logger.info("KV server started successfully on "
                    + nodeConfig.getHost() + ":" + nodeConfig.getPort());
        } catch (Exception e) {
            logger.severe("Failed to start KV server: " + e.getMessage());
            stop();
            throw new RuntimeException("Failed to start KV server", e);
        }
    }

    public void stop() {
        if (!running) {
            return;
        }
        logger.info("Stopping KV server with ID: " + nodeId);
        try {
            rpcServer.stop();
            raftGroupManager.stop();
            storageManager.stop();
        } finally {
            running = false;
        }
        logger.info("KV server stopped successfully");
    }

    /** Handles a client KV request (GET/PUT/DELETE) via the Raft groups. */
    public Response handleRequest(Request request) {
        KVMessage kv = request.getKvMessage();
        if (kv == null || kv.getOperation() == null) {
            return new Response(Status.INVALID_ARGUMENT, "Missing KV operation");
        }
        if (kv.getKey() == null) {
            return new Response(Status.INVALID_ARGUMENT, "Missing key");
        }
        byte[] key = kv.getKey().getBytes(StandardCharsets.UTF_8);
        try {
            switch (kv.getOperation()) {
                case GET: {
                    Result<byte[]> result = raftGroupManager.get(key)
                            .get(10, TimeUnit.SECONDS);
                    if (!result.isSuccess()) {
                        return new Response(result.getStatus(), result.getMessage());
                    }
                    if (result.getValue() == null) {
                        return new Response(Status.NOT_FOUND,
                                "Key not found: " + kv.getKey());
                    }
                    return new Response(Response.Status.OK, result.getValue());
                }
                case PUT: {
                    Result<Void> result = raftGroupManager.put(key, kv.getValue())
                            .get(10, TimeUnit.SECONDS);
                    return result.isSuccess()
                            ? new Response(Response.Status.OK, "Value successfully set")
                            : new Response(result.getStatus(), result.getMessage());
                }
                case DELETE: {
                    Result<Boolean> result = raftGroupManager.delete(key)
                            .get(10, TimeUnit.SECONDS);
                    return result.isSuccess()
                            ? new Response(Response.Status.OK, "Value successfully deleted")
                            : new Response(result.getStatus(), result.getMessage());
                }
                default:
                    return new Response(Status.UNIMPLEMENTED,
                            "Unsupported KV operation: " + kv.getOperation());
            }
        } catch (Exception e) {
            logger.severe("Error handling request: " + e.getMessage());
            return new Response(Status.INTERNAL_ERROR,
                    "Internal server error: " + e.getMessage());
        }
    }

    public String getNodeId() {
        return nodeId;
    }

    public boolean isRunning() {
        return running;
    }

    public ClusterManager getClusterManager() {
        return clusterManager;
    }

    public NodeManager getNodeManager() {
        return nodeManager;
    }

    public RaftGroupManager getRaftGroupManager() {
        return raftGroupManager;
    }
}
