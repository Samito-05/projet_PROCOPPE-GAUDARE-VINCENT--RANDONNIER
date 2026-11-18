package fr.cytech.diner.philosopher.graph;

/** Task sent to a worker: compute the degrees contributed by the arcs of one partition. taskId makes retries idempotent. */
public record DegreeTask(String taskId, int partition, int[] edges) { }
