package com.distributedkv.network.protocol;

/**
 * Leader's reply to a {@link FollowerReadRequestMessage}.
 *
 * Three shapes, matching the call sites in FollowerRead/RaftNode:
 * <ul>
 *   <li>safe to read immediately (follower is caught up)</li>
 *   <li>safe to read once the follower has applied up to a required index</li>
 *   <li>not safe / error, with an error message</li>
 * </ul>
 */
public class FollowerReadResponseMessage extends RaftMessage {

    private static final long serialVersionUID = 1L;

    /** The read request ID (matches the request) */
    private final String readId;

    /** Whether the follower may serve the read locally */
    private final boolean safeToRead;

    /** Index the follower must apply before reading; -1 if none required */
    private final long requiredAppliedIndex;

    /** Error message if not safe to read; null on success */
    private final String errorMessage;

    /** Safe to read immediately. */
    public FollowerReadResponseMessage(long term, String groupId, String nodeId,
                                       String readId) {
        super(Type.RESPONSE_RAFT_FOLLOWER_READ, term, groupId, nodeId);
        this.readId = readId;
        this.safeToRead = true;
        this.requiredAppliedIndex = -1;
        this.errorMessage = null;
    }

    /** Safe to read once applied up to {@code requiredAppliedIndex}. */
    public FollowerReadResponseMessage(long term, String groupId, String nodeId,
                                       String readId, long requiredAppliedIndex) {
        super(Type.RESPONSE_RAFT_FOLLOWER_READ, term, groupId, nodeId);
        this.readId = readId;
        this.safeToRead = true;
        this.requiredAppliedIndex = requiredAppliedIndex;
        this.errorMessage = null;
    }

    /** Not safe to read; carries the reason. */
    public FollowerReadResponseMessage(long term, String groupId, String nodeId,
                                       String readId, String errorMessage) {
        super(Type.RESPONSE_RAFT_FOLLOWER_READ, term, groupId, nodeId);
        this.readId = readId;
        this.safeToRead = false;
        this.requiredAppliedIndex = -1;
        this.errorMessage = errorMessage;
    }

    public String getReadId() {
        return readId;
    }

    public boolean isSafeToRead() {
        return safeToRead;
    }

    public boolean hasRequiredIndex() {
        return requiredAppliedIndex >= 0;
    }

    public long getRequiredAppliedIndex() {
        return requiredAppliedIndex;
    }

    public boolean hasError() {
        return errorMessage != null;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    @Override
    public String toString() {
        return super.toString().replaceFirst("}$",
                ", readId='" + readId + '\'' +
                ", safeToRead=" + safeToRead +
                ", requiredAppliedIndex=" + requiredAppliedIndex +
                (errorMessage != null ? ", errorMessage='" + errorMessage + '\'' : "") +
                '}');
    }
}
