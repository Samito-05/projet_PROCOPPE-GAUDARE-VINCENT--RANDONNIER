package fr.cytech.diner.philosopher.graph;

/** What the master can ask a worker. HTTP in production, direct call or fake in tests. May throw (worker down, timeout). */
public interface WorkerClient {
    DegreeResult degrees(DegreeTask task);

    void load(String graphId, int partition, int[] edges);

    /** Successors of the given nodes (all owned by {@code partition}). Duplicates allowed. @throws PartitionNotLoaded */
    int[] expand(String graphId, int partition, int[] nodes);
}
