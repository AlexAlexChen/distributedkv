package com.distributedkv.network.protocol;

/**
 * Notification emitted by AsyncApplier after a log entry has been applied
 * to the state machine (successfully or not). RaftNode uses it to complete
 * pending client requests on the leader.
 */
public class AsyncApplyNotificationMessage extends RaftMessage {

    private static final long serialVersionUID = 1L;

    /** Index of the log entry that was applied */
    private final long appliedIndex;

    /** Commit index at notification time */
    private final long commitIndex;

    /** How long applying the entry took, in milliseconds */
    private final long applyTimeMs;

    /** Error message if applying failed; null on success */
    private final String errorMessage;

    /** State machine result of applying the entry; may be null */
    private byte[] result;

    /** Successful apply. */
    public AsyncApplyNotificationMessage(long term, String groupId, String nodeId,
                                         long appliedIndex, long commitIndex,
                                         long applyTimeMs) {
        this(term, groupId, nodeId, appliedIndex, commitIndex, applyTimeMs, null);
    }

    /** Failed apply, with the error message. */
    public AsyncApplyNotificationMessage(long term, String groupId, String nodeId,
                                         long appliedIndex, long commitIndex,
                                         long applyTimeMs, String errorMessage) {
        super(Type.RESPONSE_RAFT_ASYNC_APPLY, term, groupId, nodeId);
        this.appliedIndex = appliedIndex;
        this.commitIndex = commitIndex;
        this.applyTimeMs = applyTimeMs;
        this.errorMessage = errorMessage;
    }

    public boolean isSuccess() {
        return errorMessage == null;
    }

    public long getAppliedIndex() {
        return appliedIndex;
    }

    public long getCommitIndex() {
        return commitIndex;
    }

    public long getApplyTimeMs() {
        return applyTimeMs;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public byte[] getResult() {
        return result;
    }

    public void setResult(byte[] result) {
        this.result = result;
    }

    @Override
    public String toString() {
        return super.toString().replaceFirst("}$",
                ", appliedIndex=" + appliedIndex +
                ", commitIndex=" + commitIndex +
                ", applyTimeMs=" + applyTimeMs +
                (errorMessage != null ? ", errorMessage='" + errorMessage + '\'' : "") +
                '}');
    }
}
