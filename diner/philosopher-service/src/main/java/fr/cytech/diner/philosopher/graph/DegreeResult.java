package fr.cytech.diner.philosopher.graph;

import java.util.Map;

/** Partial result: {@code out} = out-degree of the partition's source nodes, {@code in} = partial in-degree of the targets. */
public record DegreeResult(String taskId, Map<Integer, Integer> out, Map<Integer, Integer> in) { }
