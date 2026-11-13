package fr.cytech.diner.supervisor;

import fr.cytech.diner.common.ForkTable;
import fr.cytech.diner.common.LockedForkTable;
import fr.cytech.diner.common.NaiveForkTable;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class SupervisorApplication {
    public static void main(String[] args) { start(args); }

    /** Single entry point (also used by the integration tests): each service has its own config file name. */
    public static ConfigurableApplicationContext start(String... args) {
        return new SpringApplicationBuilder(SupervisorApplication.class).properties("spring.config.name=supervisor").run(args);
    }

    /**
     * supervisor.mode=naive  -> parts 2 / 3.1 (no lock, race conditions possible)
     * supervisor.mode=locked -> (critical sections under a lock, takeBoth atomic)
     */
    @Bean
    ForkTable forkTable(@Value("${supervisor.mode:locked}") String mode,
                        @Value("${supervisor.forks:5}") int forks,
                        @Value("${supervisor.race-window-ms:0}") long windowMs) {
        if (mode.equals("naive")) {
            return new NaiveForkTable(forks, () -> {
                if (windowMs > 0) try { Thread.sleep(windowMs); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            });
        }
        return new LockedForkTable(forks);
    }
}
