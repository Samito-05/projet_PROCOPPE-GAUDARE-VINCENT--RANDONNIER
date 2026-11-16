package fr.cytech.diner.philosopher.token;

/** "I want fork {@code fork}". Broadcast to everybody. (from, seq) identifies the request; (ts, from) is its priority. */
public record RequestMsg(int fork, int from, long seq, long ts) { }
