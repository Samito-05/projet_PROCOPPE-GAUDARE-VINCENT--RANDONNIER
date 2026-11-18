package fr.cytech.diner.philosopher.graph;

/** The worker does not hold this partition (it restarted, or it is a replacement worker): the master must load it first. */
public class PartitionNotLoaded extends RuntimeException {
    public PartitionNotLoaded(String graphId, int partition) { super("partition " + partition + " of graph " + graphId + " not loaded"); }
}
