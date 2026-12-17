package org.pipelineframework.representation.asyncapi;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.commons.lang3.ClassUtils;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationBindingCatalog;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationRepresentationBinding;
import org.pipelineframework.connector.asyncapi.AsyncApiRepresentationMode;
import org.pipelineframework.mapper.Mapper;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Runtime materialization of compiler-pinned AsyncAPI mapper identities. */
public final class AsyncApiRepresentationBindings {
    private static final ObjectMapper JSON = PipelineJson.mapper();

    private final AsyncApiOperationBindingCatalog catalogue;
    private final ClassLoader classLoader;
    private final Map<String, Mapper<Object, Object>> mappers = new ConcurrentHashMap<>();

    public AsyncApiRepresentationBindings(AsyncApiOperationBindingCatalog catalogue, ClassLoader classLoader) {
        this.catalogue = Objects.requireNonNull(catalogue, "AsyncAPI representation catalogue must not be null");
        this.classLoader = Objects.requireNonNull(classLoader, "AsyncAPI representation classloader must not be null");
    }

    public JsonNode toWire(String mappingKey, Object input) {
        AsyncApiOperationRepresentationBinding binding = require(mappingKey);
        Object wire = binding.mode() == AsyncApiRepresentationMode.DIRECT ? input : mapper(binding).toExternal(input);
        if (wire == null) throw new IllegalStateException("AsyncAPI request mapper returned null");
        return JSON.valueToTree(wire);
    }

    public Object fromWire(String mappingKey, JsonNode wire, Class<?> outputType) {
        AsyncApiOperationRepresentationBinding binding = require(mappingKey);
        try {
            if (binding.mode() == AsyncApiRepresentationMode.DIRECT) {
                return requireOutput(JSON.treeToValue(wire, outputType), outputType);
            }
            Class<?> representationType = Class.forName(binding.representationType().orElseThrow(), true, classLoader);
            Object external = JSON.treeToValue(wire, representationType);
            Object output = mapper(binding).fromExternal(external);
            return requireOutput(output, outputType);
        } catch (ReflectiveOperationException | JacksonException failure) {
            throw new IllegalStateException("unable to materialize pinned AsyncAPI representation", failure);
        }
    }

    private Object requireOutput(Object output, Class<?> outputType) {
        if (output == null || !ClassUtils.primitiveToWrapper(outputType).isInstance(output)) {
            throw new IllegalStateException("AsyncAPI response mapper returned an incompatible value");
        }
        return output;
    }

    private AsyncApiOperationRepresentationBinding require(String mappingKey) {
        return catalogue.find(mappingKey).orElseThrow(() ->
            new IllegalStateException("missing compiler-resolved AsyncAPI representation mapping: " + mappingKey));
    }

    @SuppressWarnings("unchecked")
    private Mapper<Object, Object> mapper(AsyncApiOperationRepresentationBinding binding) {
        return mappers.computeIfAbsent(binding.mappingKey(), ignored -> {
            try {
                Class<?> type = Class.forName(binding.mapperType().orElseThrow(), true, classLoader);
                if (!Mapper.class.isAssignableFrom(type)) {
                    throw new IllegalStateException("pinned AsyncAPI mapper does not implement Mapper: " + type.getName());
                }
                return (Mapper<Object, Object>) type.getDeclaredConstructor().newInstance();
            } catch (ReflectiveOperationException failure) {
                throw new IllegalStateException("unable to construct pinned AsyncAPI mapper", failure);
            }
        });
    }
}
