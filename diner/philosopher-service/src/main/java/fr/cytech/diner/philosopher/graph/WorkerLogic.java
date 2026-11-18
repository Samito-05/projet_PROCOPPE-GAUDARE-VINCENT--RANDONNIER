package fr.cytech.diner.philosopher.graph;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** The Worker role: pure computation on the data it receives. Stateless for degrees, holds adjacency lists for reachability. */
public class WorkerLogic implements WorkerClient {
    private final Map<String, Map<Integer, int[]>> partitions = new ConcurrentHashMap<>(); // "graph/partition" -> node -> successors

    @Override public DegreeResult degrees(DegreeTask t) {
        Map<Integer, Integer> out = new HashMap<>(), in = new HashMap<>();
        for (int i = 0; i < t.edges().length; i += 2) {
            out.merge(t.edges()[i], 1, Integer::sum);
            in.merge(t.edges()[i + 1], 1, Integer::sum);
        }
        return new DegreeResult(t.taskId(), out, in);
    }

    @Override public void load(String graphId, int partition, int[] edges) {
        Map<Integer, List<Integer>> tmp = new HashMap<>();
        for (int i = 0; i < edges.length; i += 2) tmp.computeIfAbsent(edges[i], k -> new ArrayList<>()).add(edges[i + 1]);
        Map<Integer, int[]> adj = new HashMap<>();
        tmp.forEach((u, l) -> adj.put(u, l.stream().mapToInt(Integer::intValue).toArray()));
        partitions.put(graphId + "/" + partition, adj);
    }

    @Override public int[] expand(String graphId, int partition, int[] nodes) {
        Map<Integer, int[]> adj = partitions.get(graphId + "/" + partition);
        if (adj == null) throw new PartitionNotLoaded(graphId, partition);
        return java.util.Arrays.stream(nodes).flatMap(u -> java.util.Arrays.stream(adj.getOrDefault(u, new int[0]))).toArray();
    }
}
