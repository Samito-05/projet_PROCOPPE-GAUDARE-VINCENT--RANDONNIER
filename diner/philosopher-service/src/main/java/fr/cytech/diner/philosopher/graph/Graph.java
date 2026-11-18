package fr.cytech.diner.philosopher.graph;

import java.util.Random;

/**
 * Directed graph stored as ONE flat array: edges = [u0, v0, u1, v1, ...] (arc u -> v). Compact and fast to
 * serialise (a JSON array of ints). Nodes are 0..nodes-1.
 */
public record Graph(int nodes, int[] edges) {
    public int edgeCount() { return edges.length / 2; }

    /** Random graph, reproducible with the seed (same seed = same graph = comparable benchmarks). */
    public static Graph random(int nodes, int edgeCount, long seed) {
        Random r = new Random(seed);
        int[] e = new int[edgeCount * 2];
        for (int i = 0; i < edgeCount; i++) { e[2 * i] = r.nextInt(nodes); e[2 * i + 1] = r.nextInt(nodes); }
        return new Graph(nodes, e);
    }
}
