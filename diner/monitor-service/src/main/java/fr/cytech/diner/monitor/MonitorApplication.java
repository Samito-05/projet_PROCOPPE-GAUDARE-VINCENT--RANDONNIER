package fr.cytech.diner.monitor;

import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class MonitorApplication {
    public static void main(String[] args) { start(args); }

    /** Single entry point (also used by the integration tests): each service has its own config file name. */
    public static ConfigurableApplicationContext start(String... args) {
        return new SpringApplicationBuilder(MonitorApplication.class).properties("spring.config.name=monitor").run(args);
    }
}
