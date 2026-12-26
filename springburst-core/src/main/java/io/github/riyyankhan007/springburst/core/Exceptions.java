package io.github.riyyankhan007.springburst.core;
/** Typed terminal failures. Messages never contain keys, scopes or payloads. */
public final class Exceptions {
    private Exceptions() {}
    public static final class NotFoundException extends RuntimeException { public NotFoundException() { super("key not found"); } }
    public static final class UnauthorizedException extends RuntimeException { public UnauthorizedException() { super("key unauthorized"); } }
    public static final class RejectedException extends RuntimeException { public RejectedException(String r) { super("rejected: " + r); } }
    public static final class ProtocolException extends RuntimeException { public ProtocolException(String r) { super("bulk protocol violation: " + r); } }
    public static final class DeadlineExceededException extends RuntimeException { public DeadlineExceededException() { super("deadline exceeded before dispatch"); } }
}
