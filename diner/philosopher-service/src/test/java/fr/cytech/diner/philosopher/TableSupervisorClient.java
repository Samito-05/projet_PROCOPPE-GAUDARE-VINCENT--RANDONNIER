package fr.cytech.diner.philosopher;

import fr.cytech.diner.common.ForkTable;

/** In-process supervisor: the same ForkTable as the HTTP service, without the network (fast, deterministic tests). */
class TableSupervisorClient implements SupervisorClient {
    private final ForkTable table;
    TableSupervisorClient(ForkTable table) { this.table = table; }
    @Override public boolean isFree(int fork) { return table.isFree(fork); }
    @Override public boolean take(int fork, int p) { return table.take(fork, p); }
    @Override public boolean takeBoth(int a, int b, int p) { return table.takeBoth(a, b, p); }
    @Override public void release(int fork, int p) { table.release(fork, p); }
}
