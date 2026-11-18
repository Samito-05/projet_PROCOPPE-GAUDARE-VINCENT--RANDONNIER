package fr.cytech.diner.philosopher.graph;

import java.util.ArrayList;
import java.util.List;

/**
 * Partitioning strategy: node u belongs to partition {@code u % parts} (hash partitioning), and an ARC (u,v)
 * belongs to the partition of its SOURCE u. Consequences:
 *  - each arc is in exactly ONE partition, so no arc is ever counted twice, even if v lives elsewhere;
 *  - the out-degree of u is computed entirely by one worker; the in-degree of v is a sum of partial counts.
 */
public final class Partitioner {
    private Partitioner() { }

    public static int owner(int node, int parts) { return node % parts; }

    /** Flat edge arrays, one per partition. */
    public static List<int[]> split(Graph g, int parts) {
        int[] sizes = new int[parts];
        for (int i = 0; i < g.edgeCount(); i++) sizes[owner(g.edges()[2 * i], parts)]++;
        List<int[]> out = new ArrayList<>();
        for (int p = 0; p < parts; p++) out.add(new int[sizes[p] * 2]);
        int[] fill = new int[parts];
        for (int i = 0; i < g.edgeCount(); i++) {
            int u = g.edges()[2 * i], v = g.edges()[2 * i + 1], p = owner(u, parts);
            out.get(p)[fill[p]++] = u;
            out.get(p)[fill[p]++] = v;
        }
        return out;
    }
}
