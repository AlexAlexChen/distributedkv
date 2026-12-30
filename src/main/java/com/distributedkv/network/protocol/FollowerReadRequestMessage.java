package com.distributedkv.network.protocol;

/**
 * Message sent by a follower to the leader to ask whether it is safe to
 * serve a read locally (FollowerRead optimization). The follower reports
 * the index it has applied so far; the leader replies with
 * {@link FollowerReadResponseMessage}.
 */
public class FollowerReadRequestMessage extends RaftMessage {

    private static final long serialVersionUID = 1L;

    /** The read request ID */
    private final String readId;

    /** The key to read */
    private final byte[] key;

    /** Wall-clock timestamp (ms) when the follower started the read */
    private final long readTimestamp;

    /** The follower's last applied log index at request time */
    private final long lastAppliedIndex;

    public FollowerReadRequestMessage(long term, String groupId, String nodeId,
                                      String readId, byte[] key,
                                      long readTimestamp, long lastAppliedIndex) {
        super(Type.REQUEST_RAFT_FOLLOWER_READ, term, groupId, nodeId);
        this.readId = readId;
        this.key = key;
        this.readTimestamp = readTimestamp;
        this.lastAppliedIndex = lastAppliedIndex;
    }

    public String getReadId() {
        return readId;
    }

    public byte[] getKey() {
        return key;
    }

    public long getReadTimestamp() {
        return readTimestamp;
    }

    public long getLastAppliedIndex() {
        return lastAppliedIndex;
    }

    @Override
    public String toString() {
        return super.toString().replaceFirst("}$",
                ", readId='" + readId + '\'' +
                ", readTimestamp=" + readTimestamp +
                ", lastAppliedIndex=" + lastAppliedIndex +
                '}');
    }
}
