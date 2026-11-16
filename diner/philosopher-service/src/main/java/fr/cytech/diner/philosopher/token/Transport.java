package fr.cytech.diner.philosopher.token;

/** Point-to-point messages between philosophers (HTTP in production). May throw: the network is not reliable. */
public interface Transport {
    void sendRequest(int toPeer, RequestMsg msg) throws Exception;

    /** Must return normally ONLY once the receiver has processed the token (this return is the acknowledgement). */
    void sendToken(int toPeer, TokenMsg msg) throws Exception;
}
