/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.slf4j.Logger;

import io.kroxylicious.identity.Identity;
import io.kroxylicious.identity.Principal;
import io.kroxylicious.proxy.filter.Filter;
import io.kroxylicious.proxy.filter.FilterFactory;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.service.ServiceFactory;
import io.github.tombentley.kroxylicious.manipulation.filter.budget.InflightBudget;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.filter.config.NamedService;
import io.github.tombentley.kroxylicious.manipulation.filter.config.PrincipalMatch;
import io.github.tombentley.kroxylicious.manipulation.filter.config.RecordManipulationConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ResourceControl;
import io.github.tombentley.kroxylicious.manipulation.filter.config.StepConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.SubjectMatch;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Then;
import io.github.tombentley.kroxylicious.manipulation.filter.config.TopicName;

import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

import static org.slf4j.LoggerFactory.getLogger;

/**
 * The FilterFactory (service) for the {@link RecordManipulationFilter}.
 *
 * <p>Compiles each configured {@code Manipulation} into a {@link CompiledManipulation}: its {@code when}
 * matchers (topic matcher, client subject guard) and its {@code then} clause. A manipulation with no batch
 * edit and no steps compiles to an all-keep manipulation: its matched records pass through unchanged,
 * byte-for-byte.</p>
 *
 * <p>Resource control — the process-wide inflight budget and the decode-time caps — is compiled from the
 * {@code resourceControl} configuration (the documented defaults apply when absent); the budget is created once at
 * startup and shared by every connection this filter is bound to, so over-subscription pauses socket reads instead
 * of failing or growing memory without bound.</p>
 *
 * <p>Fail-fast rules enforced here, at startup:</p>
 * <ul>
 *   <li>every configured step plugin exists and configures successfully; an unknown plugin, a plugin that fails
 *       to configure, or a plugin returning a null transform fails startup;</li>
 *   <li>the direction × error-policy matrix: {@code drop} is only legal for fetch direction and is rejected
 *       for produce direction;</li>
 *   <li>{@code shiftTimestampBy} with sub-millisecond precision (the engine shifts in whole milliseconds);</li>
 *   <li>named services with duplicate names; service creation failure closes the services already created.</li>
 * </ul>
 */
@Plugin(configType = RecordManipulationConfig.class)
public class RecordManipulation implements FilterFactory<RecordManipulationConfig, Init> {

    /**
     * Creates the factory; invoked by the plugin framework.
     */
    public RecordManipulation() {
        // created by the plugin framework
    }

    private static final Logger LOGGER = getLogger(RecordManipulation.class);

    @Override
    @SuppressFBWarnings("THROWS_METHOD_THROWS_RUNTIMEEXCEPTION") // service-creation failures are rethrown for the proxy's startup aggregation to report
    public Init initialize(FilterFactoryContext context,
                           @NonNull RecordManipulationConfig config)
            throws PluginConfigurationException {
        Objects.requireNonNull(config, "config must not be null");

        Map<String, AutoCloseable> services = createServices(context, config.services());
        List<AutoCloseable> stepClosers = new ArrayList<>();
        try {
            PluginInitializationContext initContext = new PluginInitializationContext(context, services);
            List<CompiledManipulation> compiledManipulations = new ArrayList<>(config.manipulations().size());
            for (var m : config.manipulations()) {
                ErrorPolicy errorPolicy = m.then().onError() != null ? m.then().onError() : config.onError();
                validateErrorPolicy(m.when().direction(), errorPolicy);
                rejectSubMillisecondShift(m.then());
                List<ConfiguredStep> steps = compileSteps(m.then().steps(), errorPolicy, initContext, stepClosers);
                compiledManipulations.add(new CompiledManipulation(
                        m.when().direction(),
                        subjectPredicate(m.when().clientSubject()),
                        topicPredicate(m.when().inTopic()),
                        m.then().compressionType().toCompressionType(),
                        m.then().shiftTimestampBy(),
                        errorPolicy,
                        steps));
            }
            ResourceControl resourceControl = config.resourceControl();
            InflightBudget budget = new InflightBudget(resourceControl.inflightBudgetBytes());
            LOGGER.atInfo()
                    .addKeyValue("inflightBudgetBytes", resourceControl.inflightBudgetBytes())
                    .addKeyValue("decompressedBatchLimitBytes", resourceControl.decompressedBatchLimitBytes())
                    .addKeyValue("maxRecordsPerBatch", resourceControl.maxRecordsPerBatch())
                    .log("Record manipulation filter inflight budget configured");
            return new Init(compiledManipulations, services, config.windowSize(), stepClosers, config.onError(),
                    resourceControl, budget);
        }
        catch (RuntimeException e) {
            closeQuietly(stepClosers, "step");
            closeServicesQuietly(services);
            throw e;
        }
    }

    @Override
    public Filter createFilter(FilterFactoryContext context,
                               @NonNull Init initializationData) {
        // The dispatch executor is only available once the filter is bound to a connection;
        // at initialize() time the context carries no executor.
        return new RecordManipulationFilter(initializationData, context.filterDispatchExecutor());
    }

    @Override
    @SuppressFBWarnings("THROWS_METHOD_THROWS_RUNTIMEEXCEPTION") // close() surfaces service-close failures; the proxy's teardown aggregates them
    public void close(@NonNull Init initializationData) {
        try {
            initializationData.close();
        }
        catch (RuntimeException e) {
            for (Throwable suppressed : e.getSuppressed()) {
                LOGGER.atError().setCause(suppressed).log("Error closing a service");
            }
            throw e;
        }
    }

    @SuppressFBWarnings("THROWS_METHOD_THROWS_RUNTIMEEXCEPTION") // rethrown for the caller to handle; documented at the call site
    private Map<String, AutoCloseable> createServices(FilterFactoryContext context, List<NamedService> services) {
        List<Map.Entry<String, List<NamedService>>> dupes = services.stream().collect(Collectors.groupingBy(NamedService::name))
                .entrySet().stream().filter(e -> e.getValue().size() >= 2).toList();
        if (!dupes.isEmpty()) {
            throw new PluginConfigurationException("Duplicate service names: " + dupes.stream().map(Map.Entry::getKey).collect(Collectors.joining(", ")));
        }
        Map<String, AutoCloseable> servicesMap = HashMap.newHashMap(services.size());
        try {
            for (var service : services) {
                @SuppressWarnings({ "unchecked", "rawtypes" })
                ServiceFactory<Object, AutoCloseable> serviceFactory = context.pluginInstance(ServiceFactory.class, service.type());
                servicesMap.put(service.name(), serviceFactory.create(service.config(), new ServiceInitializationContextImpl(context)));
            }
        }
        catch (RuntimeException e) {
            closeServicesQuietly(servicesMap);
            throw e;
        }
        return servicesMap;
    }

    private void closeServicesQuietly(Map<String, AutoCloseable> services) {
        closeQuietly(services.values().stream().toList(), "service");
    }

    private void closeQuietly(List<AutoCloseable> closers, String what) {
        for (int i = closers.size() - 1; i >= 0; i--) {
            try {
                closers.get(i).close();
            }
            catch (Exception exception) {
                LOGGER.atError()
                        .addKeyValue("what", what)
                        .setCause(exception)
                        .log("Error closing a resource");
            }
        }
    }

    /**
     * Resolves, configures and registers every configured step of a manipulation, at filter startup. An unknown
     * plugin, a plugin that fails to configure, or a plugin returning a null transform fails startup. Step
     * transforms (and their nested payload-scope transforms) are registered on {@code stepClosers} for close at
     * shutdown.
     */
    private static List<ConfiguredStep> compileSteps(List<StepConfig> steps,
                                                     ErrorPolicy errorPolicy,
                                                     PluginInitializationContext context,
                                                     List<AutoCloseable> stepClosers) {
        if (steps.isEmpty()) {
            return List.of();
        }
        List<ConfiguredStep> configured = new ArrayList<>(steps.size());
        for (int i = 0; i < steps.size(); i++) {
            StepConfig step = steps.get(i);
            RecordTransformService<Object> service = resolveStepPlugin(context, step.plugin(), i);
            RecordTransform transform = configureStep(service, step, i, context);
            configured.add(new ConfiguredStep(step.plugin(), transform, errorPolicy));
            stepClosers.add(() -> service.close(transform));
        }
        return List.copyOf(configured);
    }

    private static RecordTransformService<Object> resolveStepPlugin(PluginInitializationContext context,
                                                                    String plugin,
                                                                    int index) {
        try {
            @SuppressWarnings({ "unchecked", "rawtypes" })
            RecordTransformService<Object> service = (RecordTransformService<Object>) context.pluginInstance(RecordTransformService.class, plugin);
            return service;
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException(
                    "Could not resolve step plugin '" + plugin + "' (step " + index + "): " + e.getMessage(), e);
        }
    }

    @SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null at runtime; fail with a legible message, not an NPE in the pipeline
    private static RecordTransform configureStep(RecordTransformService<Object> service,
                                                 StepConfig step,
                                                 int index,
                                                 PluginInitializationContext context) {
        if (service == null) {
            throw new PluginConfigurationException("Step plugin '" + step.plugin() + "' (step " + index + ") resolved to null");
        }
        final RecordTransform transform;
        try {
            transform = service.configure(step.config(), context);
        }
        catch (RuntimeException e) {
            if (e instanceof PluginConfigurationException) {
                throw (PluginConfigurationException) e;
            }
            throw new PluginConfigurationException(
                    "Step plugin '" + step.plugin() + "' (step " + index + ") failed to configure: " + e, e);
        }
        if (transform == null) {
            throw new PluginConfigurationException(
                    "Step plugin '" + step.plugin() + "' (step " + index + ") returned a null RecordTransform");
        }
        return transform;
    }

    /**
     * Validates the direction × error-policy matrix. {@code drop} deletes the record, which is only
     * meaningful on the fetch path; on the produce path it would silently lose client data, so it is
     * rejected here. The remaining combinations are legal.
     */
    private static void validateErrorPolicy(Direction direction, ErrorPolicy errorPolicy) throws PluginConfigurationException {
        if (direction == Direction.INTO_CLUSTER && errorPolicy.policy() == ErrorPolicy.Policy.DROP) {
            throw new PluginConfigurationException(
                    "onError policy 'drop' is not legal for manipulations with direction INTO_CLUSTER; "
                            + "dropping records is only supported for direction OUT_OF_CLUSTER");
        }
    }

    private static void rejectSubMillisecondShift(Then then) throws PluginConfigurationException {
        Duration shift = then.shiftTimestampBy();
        if (shift != null) {
            final long nanos;
            try {
                nanos = shift.toNanos();
            }
            catch (ArithmeticException e) {
                throw new PluginConfigurationException("shiftTimestampBy is too large: " + shift, e);
            }
            if (nanos % 1_000_000L != 0) {
                throw new PluginConfigurationException(
                        "shiftTimestampBy has sub-millisecond precision (" + shift + "); the engine shifts timestamps in whole milliseconds");
            }
        }
    }

    private static Predicate<String> topicPredicate(@Nullable TopicName inTopic) {
        Predicate<String> topicMatcher;
        if (inTopic != null) {
            if (inTopic.withName() != null) {
                String exact = inTopic.withName();
                topicMatcher = topicName -> topicName != null && exact.equals(topicName);
            }
            else if (inTopic.withNameIn() != null) {
                var set = inTopic.withNameIn();
                topicMatcher = topicName -> topicName != null && set.contains(topicName);
            }
            else if (inTopic.withNameMatching() != null) {
                Pattern pattern = Pattern.compile(inTopic.withNameMatching());
                topicMatcher = topicName -> topicName != null && pattern.matcher(topicName).matches();
            }
            else {
                // TopicName's compact constructor makes this branch impossible
                throw new IllegalStateException("Invalid when.inTopic " + inTopic);
            }
        }
        else {
            topicMatcher = topicName -> true;
        }
        return topicMatcher;
    }

    @SuppressWarnings("removal") // Identity/Subject are deprecated-for-removal in 0.25.x; authenticatedSubject() still returns the deprecated Subject
    private static Predicate<Identity> subjectPredicate(@Nullable SubjectMatch subjectMatch) {
        Predicate<Identity> subjectPredicate;
        if (subjectMatch != null) {
            PrincipalMatch principalMatch = subjectMatch.containsPrincipal();
            if (principalMatch != null) {
                Predicate<Principal> principalPredicate = principalPredicate(principalMatch);
                subjectPredicate = subject -> subject.principals().stream().anyMatch(principalPredicate);
            }
            else {
                throw new IllegalStateException("Invalid subject match " + subjectMatch);
            }
        }
        else {
            subjectPredicate = subject -> true;
        }
        return subjectPredicate;
    }

    private static Predicate<Principal> principalPredicate(PrincipalMatch principalMatch) {
        Predicate<Principal> namePredicate;
        if (principalMatch.withName() != null) {
            String name = principalMatch.withName();
            namePredicate = principal -> name.equals(principal.name());
        }
        else if (principalMatch.withNameIn() != null) {
            var set = principalMatch.withNameIn();
            namePredicate = principal -> set.contains(principal.name());
        }
        else if (principalMatch.withNameMatching() != null) {
            Pattern pattern = Pattern.compile(principalMatch.withNameMatching());
            namePredicate = principal -> pattern.matcher(principal.name()).matches();
        }
        else {
            throw new IllegalStateException("Invalid containsPrincipal " + principalMatch);
        }
        return principal -> principal.getClass().getName().equals(principalMatch.withType())
                && namePredicate.test(principal);
    }
}
