package com.distributedkv.network.protocol;

import com.distributedkv.common.Status;

import java.util.HashMap;
import java.util.Map;

/**
 * Base class for response messages
 */
public class Response extends Message {
    private static final long serialVersionUID = 1L;

    /** Status categories used by KVServer dispatch. */
    public enum Status {
        OK, ERROR, INVALID_REQUEST
    }

    // The original request ID
    private String requestId;
    private long numericRequestId;
    private com.distributedkv.common.Status status;
    private String message;
    private KVMessage kvMessage;

    // Error code (0 means success)
    private final int errorCode;

    // Error message (null if success)
    private final String errorMessage;

    // Additional headers for routing and processing
    private final Map<String, String> headers;

    /**
     * Private constructor used by the builder
     */
    public Response() {
        super(Message.Type.RESPONSE_SUCCESS, "server", null, null);
        this.requestId = null;
        this.errorCode = 0;
        this.errorMessage = null;
        this.headers = new HashMap<>();
        this.status = com.distributedkv.common.Status.OK;
    }

    public Response(Status status, String message) {
        super(status == Status.OK ? Message.Type.RESPONSE_SUCCESS : Message.Type.RESPONSE_ERROR,
                "server", null, null);
        this.requestId = null;
        this.errorCode = status == Status.OK ? 0 : 1;
        this.errorMessage = status == Status.OK ? null : message;
        this.headers = new HashMap<>();
        this.status = status == Status.OK ? com.distributedkv.common.Status.OK
                : status == Status.INVALID_REQUEST
                        ? com.distributedkv.common.Status.INVALID_REQUEST
                        : com.distributedkv.common.Status.INTERNAL_ERROR;
        this.message = message;
    }

    public Response(com.distributedkv.common.Status status, String message) {
        super(status.isOk() ? Message.Type.RESPONSE_SUCCESS : Message.Type.RESPONSE_ERROR,
                "server", null, null);
        this.requestId = null;
        this.errorCode = status.getCode();
        this.errorMessage = status.isOk() ? null : message;
        this.headers = new HashMap<>();
        this.status = status;
        this.message = message;
    }

    /** Successful GET-style response carrying a value. */
    public Response(Status status, byte[] value) {
        this(status, (String) null);
        this.kvMessage = new KVMessage();
        this.kvMessage.setValue(value);
        this.kvMessage.setSuccess(status == Status.OK);
    }

    public com.distributedkv.common.Status getStatus() {
        return status != null ? status
                : com.distributedkv.common.Status.fromCode(errorCode);
    }

    public void setStatus(com.distributedkv.common.Status status) {
        this.status = status;
    }

    public String getMessage() {
        return message != null ? message : errorMessage;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public KVMessage getKvMessage() {
        return kvMessage;
    }

    public void setKvMessage(KVMessage kvMessage) {
        this.kvMessage = kvMessage;
    }

    public long getNumericRequestId() {
        return numericRequestId;
    }

    protected Response(Builder builder) {
        super(builder.type, builder.sourceNodeId, builder.destNodeId, builder.groupId);
        this.requestId = builder.requestId;
        this.errorCode = builder.errorCode;
        this.errorMessage = builder.errorMessage;
        this.headers = new HashMap<>(builder.headers);
    }

    /**
     * Get the original request ID
     *
     * @return the request ID
     */
    public String getRequestId() {
        return requestId;
    }

    public void setRequestId(String requestId) {
        this.requestId = requestId;
    }

    public void setRequestId(long requestId) {
        this.numericRequestId = requestId;
        this.requestId = Long.toString(requestId);
    }

    /**
     * Get the error code
     *
     * @return the error code (0 means success)
     */
    public int getErrorCode() {
        return errorCode;
    }

    /**
     * Get the error message
     *
     * @return the error message (null if success)
     */
    public String getErrorMessage() {
        return errorMessage;
    }

    /**
     * Check if the response is successful
     *
     * @return true if the response is successful
     */
    public boolean isSuccess() {
        return status != null ? status.isOk() : errorCode == 0;
    }

    /**
     * Get the headers map
     *
     * @return the headers map
     */
    public Map<String, String> getHeaders() {
        return headers;
    }

    /**
     * Get a header value
     *
     * @param key the header key
     * @return the header value or null if not found
     */
    public String getHeader(String key) {
        return headers.get(key);
    }

    /**
     * Convert this response to a Result
     *
     * @param <T> the result data type
     * @param data the result data
     * @return a Result object
     */
    public <T> com.distributedkv.common.Result<T> toResult(T data) {
        if (isSuccess()) {
            return com.distributedkv.common.Result.success(data);
        } else {
            com.distributedkv.common.Status status = com.distributedkv.common.Status.fromCode(errorCode);
            if (status == com.distributedkv.common.Status.UNKNOWN_ERROR && errorCode != 0) {
                // Use the error message as is for unknown error codes
                return com.distributedkv.common.Result.fail(status, errorMessage);
            } else {
                return com.distributedkv.common.Result.fail(status, errorMessage);
            }
        }
    }

    /**
     * Convert this response to a Result with no data
     *
     * @param <T> the result data type
     * @return a Result object
     */
    public <T> com.distributedkv.common.Result<T> toResult() {
        if (isSuccess()) {
            return com.distributedkv.common.Result.success();
        } else {
            com.distributedkv.common.Status status = com.distributedkv.common.Status.fromCode(errorCode);
            if (status == com.distributedkv.common.Status.UNKNOWN_ERROR && errorCode != 0) {
                // Use the error message as is for unknown error codes
                return com.distributedkv.common.Result.fail(status, errorMessage);
            } else {
                return com.distributedkv.common.Result.fail(status, errorMessage);
            }
        }
    }

    @Override
    public String toString() {
        return "Response{" +
                "id='" + getId() + '\'' +
                ", type=" + getMessageType() +
                ", requestId='" + requestId + '\'' +
                ", errorCode=" + errorCode +
                ", errorMessage='" + errorMessage + '\'' +
                ", sourceNodeId='" + getSourceNodeId() + '\'' +
                ", destNodeId='" + getDestNodeId() + '\'' +
                ", groupId='" + getGroupId() + '\'' +
                '}';
    }

    /**
     * Builder class for creating responses
     */
    public static class Builder {
        protected Type type;
        protected String sourceNodeId;
        protected String destNodeId;
        protected String groupId;
        protected String requestId;
        protected int errorCode = 0;
        protected String errorMessage = null;
        protected Map<String, String> headers = new HashMap<>();

        /**
         * Set the response type
         *
         * @param type the response type
         * @return this builder for chaining
         */
        public Builder withType(Type type) {
            this.type = type;
            return this;
        }

        /**
         * Set the source node identifier
         *
         * @param sourceNodeId the source node ID
         * @return this builder for chaining
         */
        public Builder withSourceNodeId(String sourceNodeId) {
            this.sourceNodeId = sourceNodeId;
            return this;
        }

        /**
         * Set the destination node identifier
         *
         * @param destNodeId the destination node ID
         * @return this builder for chaining
         */
        public Builder withDestNodeId(String destNodeId) {
            this.destNodeId = destNodeId;
            return this;
        }

        /**
         * Set the group identifier
         *
         * @param groupId the group ID
         * @return this builder for chaining
         */
        public Builder withGroupId(String groupId) {
            this.groupId = groupId;
            return this;
        }

        /**
         * Set the original request ID
         *
         * @param requestId the request ID
         * @return this builder for chaining
         */
        public Builder withRequestId(String requestId) {
            this.requestId = requestId;
            return this;
        }

        /**
         * Set the error code
         *
         * @param errorCode the error code
         * @return this builder for chaining
         */
        public Builder withErrorCode(int errorCode) {
            this.errorCode = errorCode;
            return this;
        }

        /**
         * Set the error message
         *
         * @param errorMessage the error message
         * @return this builder for chaining
         */
        public Builder withErrorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
            return this;
        }

        /**
         * Set the error from a Status
         *
         * @param status the status
         * @param message optional additional message
         * @return this builder for chaining
         */
        public Builder withError(com.distributedkv.common.Status status, String message) {
            this.errorCode = status.getCode();
            this.errorMessage = message != null ? message : status.getMessage();
            return this;
        }

        /**
         * Add a header
         *
         * @param key the header key
         * @param value the header value
         * @return this builder for chaining
         */
        public Builder withHeader(String key, String value) {
            this.headers.put(key, value);
            return this;
        }

        /**
         * Build the response
         *
         * @return a new Response object
         */
        public Response build() {
            if (type == null) {
                type = Message.Type.RESPONSE_SUCCESS;
            }
            return new Response(this);
        }
    }
}
