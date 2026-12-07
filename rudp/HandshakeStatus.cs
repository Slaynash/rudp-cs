namespace rudpLib.rudp;

public enum HandshakeStatus : byte
{
    OK = 1,
    ERROR_BAD_VERSION = 2,
    ERROR_CLOSING = 3
}