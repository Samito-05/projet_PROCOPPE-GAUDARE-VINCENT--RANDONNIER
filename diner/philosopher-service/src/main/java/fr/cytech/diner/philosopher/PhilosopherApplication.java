package fr.cytech.diner.philosopher;

import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class PhilosopherApplication {
    public static void main(String[] args) { start(args); }

    /** Single entry point (also used by the integration tests): each service has its own config file name. */
    public static ConfigurableApplicationContext start(String... args) {
        return new SpringApplicationBuilder(PhilosopherApplication.class).properties("spring.config.name=philosopher").run(args);
    }
}
