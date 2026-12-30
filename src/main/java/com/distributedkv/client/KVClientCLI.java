package com.distributedkv.client;

import com.distributedkv.common.Result;
import com.distributedkv.config.NodeConfig;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.Scanner;

/**
 * Command-line client referenced by bin/client-cli.sh
 * (com.distributedkv.client.KVClientCLI; the class did not exist).
 *
 * Usage:
 *   KVClientCLI [--config config/client.conf] [--server host:port] <command>
 *   commands: put KEY VALUE | get KEY | delete KEY | scan START END |
 *             stats | interactive
 */
public class KVClientCLI {

    public static void main(String[] args) {
        String server = "localhost:10000";
        int i = 0;
        while (i < args.length) {
            if (args[i].equals("--config") || args[i].equals("-c")) {
                i += 2; // accepted for script compatibility; --server wins
            } else if (args[i].equals("--server") || args[i].equals("-s")) {
                server = args[i + 1];
                i += 2;
            } else {
                break;
            }
        }
        String command = i < args.length ? args[i] : "interactive";
        String[] rest = new String[Math.max(0, args.length - i - 1)];
        System.arraycopy(args, i + 1, rest, 0, rest.length);

        int colon = server.lastIndexOf(':');
        Properties properties = new Properties();
        properties.setProperty("node.id", "node1");
        properties.setProperty("node.host", colon > 0 ? server.substring(0, colon) : server);
        properties.setProperty("node.port", colon > 0 ? server.substring(colon + 1) : "10000");
        NodeConfig nodeConfig = new NodeConfig(properties);

        KVClientImpl client = new KVClientImpl(
                Collections.singletonList(nodeConfig),
                1, 3, 500, 30000, 10000);
        int exitCode;
        try {
            exitCode = execute(client, command, rest);
        } finally {
            client.close();
        }
        System.exit(exitCode);
    }

    private static int execute(KVClient client, String command, String[] args) {
        switch (command) {
            case "put": {
                if (args.length < 2) {
                    System.err.println("Usage: put KEY VALUE");
                    return 2;
                }
                Result<Void> result = client.put(args[0],
                        args[1].getBytes(StandardCharsets.UTF_8));
                if (result.isSuccess()) {
                    System.out.println("OK");
                    return 0;
                }
                System.out.println("ERROR " + result.getStatus() + ": " + result.getMessage());
                return 1;
            }
            case "get": {
                if (args.length < 1) {
                    System.err.println("Usage: get KEY");
                    return 2;
                }
                Result<byte[]> result = client.get(args[0]);
                if (result.isSuccess() && result.getValue() != null) {
                    System.out.println(new String(result.getValue(), StandardCharsets.UTF_8));
                    return 0;
                }
                System.out.println("NOT_FOUND");
                return 1;
            }
            case "delete": {
                if (args.length < 1) {
                    System.err.println("Usage: delete KEY");
                    return 2;
                }
                Result<Void> result = client.delete(args[0]);
                if (result.isSuccess()) {
                    System.out.println("OK");
                    return 0;
                }
                System.out.println("ERROR " + result.getStatus() + ": " + result.getMessage());
                return 1;
            }
            case "scan": {
                if (args.length < 2) {
                    System.err.println("Usage: scan START END");
                    return 2;
                }
                Result<Map<String, byte[]>> result = client.getRange(args[0], args[1]);
                if (result.isSuccess() && result.getValue() != null) {
                    result.getValue().forEach((k, v) -> System.out.println(
                            k + "=" + new String(v, StandardCharsets.UTF_8)));
                    return 0;
                }
                System.out.println("ERROR " + result.getStatus() + ": " + result.getMessage());
                return 1;
            }
            case "stats":
                System.out.println("ERROR UNIMPLEMENTED: server does not expose a stats operation");
                return 1;
            case "interactive":
                return interactive(client);
            default:
                System.err.println("Unknown command: " + command);
                System.err.println("Commands: put KEY VALUE | get KEY | delete KEY | "
                        + "scan START END | stats | interactive");
                return 2;
        }
    }

    private static int interactive(KVClient client) {
        System.out.println("DistributedKV CLI. Commands: put KEY VALUE, get KEY, "
                + "delete KEY, scan START END, exit");
        Scanner scanner = new Scanner(System.in);
        while (true) {
            System.out.print("dkv> ");
            System.out.flush();
            if (!scanner.hasNextLine()) {
                return 0;
            }
            String line = scanner.nextLine().trim();
            if (line.isEmpty()) {
                continue;
            }
            if (line.equals("exit") || line.equals("quit")) {
                return 0;
            }
            String[] parts = line.split("\\s+", 3);
            String[] rest = new String[parts.length - 1];
            System.arraycopy(parts, 1, rest, 0, rest.length);
            if (parts[0].equals("put") && rest.length == 2) {
                // value may contain spaces; split already kept it together
            }
            execute(client, parts[0], rest);
        }
    }
}
