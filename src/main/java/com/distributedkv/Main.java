package com.distributedkv;

import com.distributedkv.config.ClusterConfig;
import com.distributedkv.config.NodeConfig;
import com.distributedkv.config.RaftConfig;
import com.distributedkv.config.StorageConfig;
import com.distributedkv.server.KVServer;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Server entry point (referenced by build.gradle's application plugin and
 * bin/start-server.sh; the file was previously empty).
 *
 * Usage:
 *   java -jar distributedkv-1.0-SNAPSHOT-all.jar [-c config/server.conf]
 *        [-n nodeId] [-p port] [--host host] [--data-dir dir]
 *        [--seed-nodes host:port,...] [--node-ids id,...]
 *        [--shards N] [--replication N] [--storage-type ROCKSDB|BTREE|HASHTABLE]
 *
 * Single-node demo:
 *   java -jar ... -n node1 -p 10000 --seed-nodes localhost:10000 \
 *        --node-ids node1 --shards 1 --replication 1 --data-dir data/node1
 */
public class Main {

    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        String configPath = null;

        // First pass: find -c/--config so file values load before overrides.
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals("-c") || args[i].equals("--config")) {
                configPath = args[i + 1];
            }
        }
        if (configPath != null) {
            try (InputStream in = new FileInputStream(configPath)) {
                properties.load(in);
            } catch (IOException e) {
                System.err.println("Could not read config " + configPath
                        + " (" + e.getMessage() + "); using defaults + CLI overrides");
            }
        }

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "-c":
                case "--config":
                    i++;
                    break;
                case "-n":
                case "--node-id":
                    properties.setProperty("node.id", args[++i]);
                    break;
                case "-p":
                case "--port":
                    properties.setProperty("node.port", args[++i]);
                    break;
                case "--host":
                    properties.setProperty("node.host", args[++i]);
                    break;
                case "--data-dir":
                    properties.setProperty("node.data.dir", args[++i]);
                    properties.setProperty("storage.data.dir", args[i]);
                    break;
                case "--seed-nodes":
                    properties.setProperty("cluster.seed.nodes", args[++i]);
                    break;
                case "--node-ids":
                    properties.setProperty("cluster.node.ids", args[++i]);
                    break;
                case "--shards":
                    properties.setProperty("cluster.shard.count", args[++i]);
                    break;
                case "--replication":
                    properties.setProperty("cluster.replication.factor", args[++i]);
                    break;
                case "--storage-type":
                    properties.setProperty("storage.type", args[++i]);
                    break;
                case "-h":
                case "--help":
                    printUsage();
                    return;
                default:
                    System.err.println("Unknown argument: " + args[i]);
                    printUsage();
                    System.exit(2);
            }
        }

        NodeConfig nodeConfig = new NodeConfig(properties);
        ClusterConfig clusterConfig = new ClusterConfig(properties);
        RaftConfig raftConfig = new RaftConfig(properties);
        StorageConfig storageConfig = new StorageConfig(properties);

        KVServer server = new KVServer(nodeConfig.getNodeId(), nodeConfig,
                clusterConfig, raftConfig, storageConfig);
        server.start();
        System.out.println("DistributedKV node " + nodeConfig.getNodeId()
                + " listening on " + nodeConfig.getHost() + ":" + nodeConfig.getPort()
                + " (data dir: " + storageConfig.getDataDir() + ")");
        System.out.flush();

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop();
            latch.countDown();
        }));
        latch.await();
    }

    private static void printUsage() {
        System.out.println("Usage: Main [-c config] [-n nodeId] [-p port] [--host host]");
        System.out.println("            [--data-dir dir] [--seed-nodes host:port,...]");
        System.out.println("            [--node-ids id,...] [--shards N] [--replication N]");
        System.out.println("            [--storage-type ROCKSDB|BTREE|HASHTABLE]");
    }
}
