/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

import io.kroxylicious.proxy.KafkaProxy;
import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.config.Configuration;
import io.kroxylicious.proxy.config.ServiceBasedPluginFactoryRegistry;
import io.kroxylicious.proxy.internal.config.Features;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

/**
 * Minimal launcher for the demo proxy: Kroxylicious does not publish a runnable distribution, so the demo
 * drives {@link KafkaProxy} from a one-file main. Usage:
 *
 * <pre>java -cp classes:&lt;cp&gt; DemoProxy &lt;proxy-config.yaml&gt;</pre>
 *
 * <p>A configuration that fails binding, plugin instantiation or service wiring fails startup with an error
 * naming the offending entry — the scenarios under {@code demo/} exploit exactly this to demonstrate when
 * a broken configuration is detected (at startup, not at record time).</p>
 */
public class DemoProxy {
    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.err.println("usage: DemoProxy <proxy-config.yaml>");
            System.exit(2);
        }
        Configuration configuration;
        try (InputStream in = Files.newInputStream(Path.of(args[0]))) {
            configuration = new ConfigParser().parseConfiguration(in);
        }
        KafkaProxy proxy = new KafkaProxy(new ServiceBasedPluginFactoryRegistry(), configuration,
                Features.defaultFeatures());
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                proxy.shutdown().get();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "demo-proxy-shutdown"));
        proxy.startup().whenComplete((v, e) -> {
            if (e != null) {
                e.printStackTrace();
                System.exit(1);
            }
            System.out.println("demo proxy ready");
        });
        new CountDownLatch(1).await();
    }
}
