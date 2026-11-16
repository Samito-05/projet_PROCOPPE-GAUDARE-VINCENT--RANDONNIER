package fr.cytech.diner.philosopher.token;

import java.util.Map;

/**
 * The token of a fork = the exclusive right to use it. It travels from philosopher to philosopher.
 *
 * @param version transfer counter, +1 at each transfer: makes the transfer idempotent (a re-sent token is recognised)
 * @param granted for each philosopher, the highest request number already served: a request with a
 *                higher number is still pending. Travelling with the token, it is the only "queue" state
 *                that must not be lost.
 */
public record TokenMsg(int fork, int from, long version, Map<Integer, Long> granted) { }
