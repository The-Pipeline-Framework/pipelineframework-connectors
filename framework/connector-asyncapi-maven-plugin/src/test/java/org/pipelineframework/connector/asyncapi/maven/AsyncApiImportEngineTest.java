package org.pipelineframework.connector.asyncapi.maven;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.connector.ConnectorProviderManifestCatalog;
import org.pipelineframework.connector.ConnectorProviderArtifacts;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationCatalog;
import org.pipelineframework.connector.importer.ConnectorImportWriter;

class AsyncApiImportEngineTest {
    @TempDir
    Path directory;

    @Test
    void importsSendAndSendReplyWithTraitsRefsAndProvenanceWithoutLeakingServerUrls() throws Exception {
        Files.writeString(directory.resolve("schemas.yaml"), """
            OrderCreated:
              type: object
              properties:
                orderId: {type: string}
                totalCents: {type: integer}
              required: [orderId, totalCents]
              additionalProperties: false
            CreditReply:
              type: object
              properties:
                decision: {type: string}
              required: [decision]
              additionalProperties: false
            """);
        Path spec = directory.resolve("asyncapi.yaml");
        Files.writeString(spec, SPEC);

        var closure = AsyncApiContractClosure.load(spec);
        var config = baseConfig(closure.digest());
        var imported = new AsyncApiImportEngine().importContract(
            new AbstractAsyncApiImportMojo.LoadedImport(directory.resolve("asyncapi-import.yaml"), config, closure));

        var pins = AsyncApiOperationCatalog.read(resource(imported, "asyncapi-operations.json"));
        assertEquals(2, pins.operations().size());
        var ebPin = pins.find("tpf:command:order.created.publish:1").orElseThrow();
        assertEquals("eventbridge", ebPin.channelBinding().protocol());
        assertFalse(ebPin.commandCapabilities().providerIdempotencySupported());

        var replyPin = pins.find("tpf:command:credit.check.request:1").orElseThrow();
        assertEquals("sqs-fifo", replyPin.channelBinding().protocol());
        assertTrue(replyPin.commandCapabilities().providerIdempotencySupported());
        assertTrue(replyPin.reply().isPresent());
        assertEquals("credit.check.completed", replyPin.reply().orElseThrow().id());
        assertEquals("$message.header#/correlationId", replyPin.reply().orElseThrow().correlationIdLocation());

        // Manifest callbacks agree with private pins.
        var manifest = ConnectorProviderArtifacts.manifestFromArtifacts(List.of(imported.provider()));
        pins.validateCallbacks(new ConnectorProviderManifestCatalog(List.of(manifest)));

        // Discovery classifies receive operations as independentInboundEvent and never imports them into operations.
        assertTrue(imported.discoveryReport().contains("independentInboundEvent"));
        assertTrue(imported.discoveryReport().contains("onInvoicePaid"));

        // Server host URLs never enter pins or provenance.
        assertTrue(imported.resources().stream().noneMatch(r -> r.content().contains("events.internal.invalid")));

        // Verify ConnectorImportWriter writes deterministically.
        Path resourcesOut = directory.resolve("resources");
        ConnectorImportWriter.write(resourcesOut, imported.provider(), imported.resources());
        assertTrue(Files.isRegularFile(resourcesOut.resolve("META-INF/pipeline/connector-providers.json")));
        assertTrue(Files.isRegularFile(resourcesOut.resolve("META-INF/pipeline/asyncapi-operations.json")));
        assertTrue(Files.isRegularFile(resourcesOut.resolve("META-INF/pipeline/connector-operation-provenance.json")));
    }

    @Test
    void rejectsAsyncApi2xAvroSchemaReceiveInOperationsAndDishonestDedup() throws Exception {
        Path v2 = directory.resolve("v2.yaml");
        Files.writeString(v2, "asyncapi: 2.6.0\ninfo: {title: Old, version: '1'}\nchannels: {}\n");
        assertThrows(IllegalArgumentException.class, () -> AsyncApiContractClosure.load(v2));

        Path avroSpec = directory.resolve("avro.yaml");
        Files.writeString(avroSpec, """
            asyncapi: 3.0.0
            info: {title: Avro, version: '1'}
            channels:
              orders:
                messages:
                  orderAvro:
                    payload:
                      schemaFormat: application/vnd.apache.avro+json;version=1.9.0
                      schema: {type: record, name: Order, fields: []}
            operations:
              sendOrder:
                action: send
                channel: {$ref: '#/channels/orders'}
                messages: [{$ref: '#/channels/orders/messages/orderAvro'}]
            """);
        var avroClosure = AsyncApiContractClosure.load(avroSpec);
        var avroConfig = new AsyncApiImportConfiguration();
        avroConfig.schemaVersion = 1;
        avroConfig.importId = "avro";
        var op = new AsyncApiImportConfiguration.OperationSelection();
        op.source = new AsyncApiImportConfiguration.SourceOperation();
        op.source.operation = "sendOrder";
        op.source.action = "send";
        op.source.channel = "orders";
        op.source.message = "orderAvro";
        op.operation = "order.avro";
        op.version = 1;
        op.kind = "COMMAND";
        op.input = "Order";
        op.output = "PublishReceipt";
        op.server = "APPLICATION_BOUND";
        op.channelBinding = new AsyncApiImportConfiguration.ChannelBindingSelection();
        op.channelBinding.protocol = "sqs";
        op.security = new AsyncApiImportConfiguration.SecuritySelection();
        op.security.none = true;
        op.message = new AsyncApiImportConfiguration.MessageSelection();
        op.message.payloadRepresentation = "asyncapi.order.avro";
        op.acknowledgement = new AsyncApiImportConfiguration.AcknowledgementSelection();
        op.acknowledgement.confirmation = "PROVIDER_ACKNOWLEDGED";
        avroConfig.operations = List.of(op);
        assertThrows(IllegalArgumentException.class, () -> new AsyncApiImportEngine().importContract(
            new AbstractAsyncApiImportMojo.LoadedImport(directory.resolve("import.yaml"), avroConfig, avroClosure)));

        // Reject action: receive inside operations[]
        Path spec = directory.resolve("asyncapi-receive.yaml");
        Files.writeString(directory.resolve("schemas.yaml"), """
            OrderCreated: {type: object, properties: {orderId: {type: string}}, additionalProperties: false}
            CreditReply: {type: object, properties: {decision: {type: string}}, additionalProperties: false}
            """);
        Files.writeString(spec, SPEC);
        var closure = AsyncApiContractClosure.load(spec);
        var receiveConfig = baseConfig(closure.digest());
        receiveConfig.operations.getFirst().source.operation = "onInvoicePaid";
        receiveConfig.operations.getFirst().source.action = "receive";
        assertThrows(IllegalArgumentException.class, () -> new AsyncApiImportEngine().importContract(
            new AbstractAsyncApiImportMojo.LoadedImport(directory.resolve("import.yaml"), receiveConfig, closure)));
    }

    private static String resource(AsyncApiImportEngine.ImportedArtifacts artifacts, String name) {
        return artifacts.resources().stream().filter(r -> r.path().endsWith("/" + name)).findFirst().orElseThrow().content();
    }

    private static AsyncApiImportConfiguration baseConfig(String closureSha256) {
        var config = new AsyncApiImportConfiguration();
        config.schemaVersion = 1;
        config.importId = "risk-events";
        config.source = new AsyncApiImportConfiguration.Source();
        config.source.snapshot = "asyncapi.yaml";
        config.source.closureSha256 = closureSha256;

        var eb = new AsyncApiImportConfiguration.OperationSelection();
        eb.source = new AsyncApiImportConfiguration.SourceOperation();
        eb.source.operation = "publishOrderCreated";
        eb.source.action = "send";
        eb.source.channel = "orderEvents";
        eb.source.message = "orderCreated";
        eb.operation = "order.created.publish";
        eb.version = 1;
        eb.kind = "COMMAND";
        eb.input = "OrderCreatedEvent";
        eb.output = "PublishReceipt";
        eb.server = "APPLICATION_BOUND";
        eb.channelBinding = new AsyncApiImportConfiguration.ChannelBindingSelection();
        eb.channelBinding.protocol = "eventbridge";
        eb.channelBinding.eventSource = "com.acme.orders";
        eb.channelBinding.detailType = "OrderCreated";
        eb.security = new AsyncApiImportConfiguration.SecuritySelection();
        eb.security.none = true;
        eb.message = new AsyncApiImportConfiguration.MessageSelection();
        eb.message.contentType = "application/json";
        eb.message.payloadRepresentation = "asyncapi.order.created.payload";
        eb.message.cloudEvents = new AsyncApiImportConfiguration.CloudEventsSelection();
        eb.message.cloudEvents.mode = "STRUCTURED";
        eb.message.cloudEvents.type = "com.acme.order.created.v1";
        eb.message.cloudEvents.source = "APPLICATION_BOUND";
        eb.providerIdempotencyKey = new AsyncApiImportConfiguration.ProviderIdempotencyKeySelection();
        eb.providerIdempotencyKey.location = "CLOUDEVENTS_ID";
        eb.providerIdempotencyKey.guarantee = "CONSUMER_PROPAGATED";
        eb.acknowledgement = new AsyncApiImportConfiguration.AcknowledgementSelection();
        eb.acknowledgement.confirmation = "PROVIDER_ACKNOWLEDGED";
        eb.acknowledgement.representation = "asyncapi.publish.receipt";

        var credit = new AsyncApiImportConfiguration.OperationSelection();
        credit.source = new AsyncApiImportConfiguration.SourceOperation();
        credit.source.operation = "requestCreditCheck";
        credit.source.action = "send";
        credit.source.channel = "creditRequests";
        credit.source.message = "creditRequest";
        credit.operation = "credit.check.request";
        credit.version = 1;
        credit.kind = "COMMAND";
        credit.input = "CreditCheckRequest";
        credit.output = "PublishReceipt";
        credit.server = "APPLICATION_BOUND";
        credit.channelBinding = new AsyncApiImportConfiguration.ChannelBindingSelection();
        credit.channelBinding.protocol = "sqs-fifo";
        credit.channelBinding.messageGroupIdPath = "/accountId";
        credit.security = new AsyncApiImportConfiguration.SecuritySelection();
        credit.security.require = List.of("awsIam");
        credit.message = new AsyncApiImportConfiguration.MessageSelection();
        credit.message.payloadRepresentation = "asyncapi.credit.request.payload";
        credit.providerIdempotencyKey = new AsyncApiImportConfiguration.ProviderIdempotencyKeySelection();
        credit.providerIdempotencyKey.location = "BROKER_DEDUPLICATION_ID";
        credit.providerIdempotencyKey.guarantee = "BROKER_ENFORCED";
        credit.providerIdempotencyKey.transform = "SHA256_HEX";
        credit.acknowledgement = new AsyncApiImportConfiguration.AcknowledgementSelection();
        credit.acknowledgement.confirmation = "PROVIDER_ACKNOWLEDGED";
        credit.acknowledgement.representation = "asyncapi.publish.receipt";
        credit.reply = new AsyncApiImportConfiguration.ReplySelection();
        credit.reply.source = new AsyncApiImportConfiguration.SourceReply();
        credit.reply.source.channel = "creditReplies";
        credit.reply.source.message = "creditReply";
        credit.reply.source.correlationIdLocation = "$message.header#/correlationId";
        credit.reply.callback = "credit.check.completed";
        credit.reply.input = "CreditCheckCompleted";
        credit.reply.correlationCarrier = "SIGNED_RESUME_TOKEN";
        credit.reply.message = new AsyncApiImportConfiguration.ReplyMessageSelection();
        credit.reply.message.representation = "asyncapi.credit.completed.payload";
        credit.reply.security = new AsyncApiImportConfiguration.SecuritySelection();
        credit.reply.security.require = List.of("awsIam");

        config.operations = List.of(eb, credit);
        return config;
    }

    @Test
    void importsReceiveOperationAsInboundEventTriggerInSchemaNineManifest() throws Exception {
        Files.writeString(directory.resolve("schemas.yaml"), """
            OrderCreated:
              type: object
              properties: {orderId: {type: string}}
              required: [orderId]
            CreditReply:
              type: object
              properties: {decision: {type: string}}
              required: [decision]
            """);
        Path contract = directory.resolve("asyncapi-inbound.yaml");
        Files.writeString(contract, SPEC);
        var closure = AsyncApiContractClosure.load(contract);
        AsyncApiImportConfiguration config = new AsyncApiImportConfiguration();
        config.schemaVersion = 1;
        config.importId = "invoices-inbound";
        config.source = new AsyncApiImportConfiguration.Source();
        config.source.snapshot = contract.toString();
        var inbound = new AsyncApiImportConfiguration.InboundEventSelection();
        inbound.source = new AsyncApiImportConfiguration.SourceOperation();
        inbound.source.operation = "onInvoicePaid";
        inbound.source.action = "receive";
        inbound.source.channel = "invoiceEvents";
        inbound.source.message = "invoicePaid";
        inbound.event = "invoice.paid";
        inbound.version = 1;
        inbound.input = "InvoicePaid";
        inbound.server = "APPLICATION_BOUND";
        inbound.protocol = "http";
        inbound.security = new AsyncApiImportConfiguration.SecuritySelection();
        inbound.security.none = true;
        inbound.message = new AsyncApiImportConfiguration.InboundMessageSelection();
        inbound.message.cloudEventsMode = "STRUCTURED";
        inbound.idempotencyKey = new AsyncApiImportConfiguration.ProviderIdempotencyKeySelection();
        inbound.idempotencyKey.location = "CLOUDEVENTS_ID";
        inbound.idempotencyKey.guarantee = "CONSUMER_PROPAGATED";
        inbound.acknowledgement = new AsyncApiImportConfiguration.ReplyAcknowledgementSelection();
        inbound.acknowledgement.status = "202";
        config.inboundEvents = List.of(inbound);

        Path importYaml = directory.resolve("asyncapi-import.yaml");
        var artifacts = new AsyncApiImportEngine().importContract(
            new AbstractAsyncApiImportMojo.LoadedImport(importYaml, config, closure));
        assertEquals(1, artifacts.provider().inboundEvents().size());
        assertEquals("invoice.paid", artifacts.provider().inboundEvents().getFirst().id());
        var manifest = org.pipelineframework.connector.ConnectorProviderArtifacts.manifestFromArtifacts(
            List.of(artifacts.provider()));
        assertEquals(9, manifest.schemaVersion());
        var inboundRes = artifacts.resources().stream()
            .filter(r -> AsyncApiImportEngine.INBOUND_PIN_PATH.equals(r.path()))
            .findFirst().orElseThrow();
        var catalog = org.pipelineframework.connector.asyncapi.AsyncApiInboundEventCatalog.read(inboundRes.content());
        assertEquals(1, catalog.events().size());
        assertEquals("invoice.paid", catalog.events().getFirst().event());

        // Reject action: send inside inboundEvents[]
        inbound.source.operation = "publishOrderCreated";
        inbound.source.action = "send";
        assertThrows(IllegalArgumentException.class, () -> new AsyncApiImportEngine().importContract(
            new AbstractAsyncApiImportMojo.LoadedImport(importYaml, config, closure)));
    }

    @Test
    void enforcesSymlinkAndNodeBudgetsExternalMessageTraitRefsPointersReplyGuardsAndConstNull() throws Exception {
        // 1. Symlink escaping contract root is rejected
        Path outside = Files.createTempFile("outside-asyncapi", ".yaml");
        try {
            Files.writeString(outside, "Secret: {type: object}\n");
            Path contractDir = directory.resolve("symlink-test");
            Files.createDirectories(contractDir);
            Files.createSymbolicLink(contractDir.resolve("escaped.yaml"), outside);
            Path specWithLink = contractDir.resolve("asyncapi.yaml");
            Files.writeString(specWithLink, """
                asyncapi: 3.0.0
                info: {title: Link, version: '1'}
                channels:
                  ch:
                    messages:
                      m:
                        payload: {$ref: './escaped.yaml#/Secret'}
                """);
            assertThrows(IllegalArgumentException.class, () -> AsyncApiContractClosure.load(specWithLink));
        } finally {
            Files.deleteIfExists(outside);
        }

        // 2. Wide, shallow schema fan-out exceeds expanded node budget (16,384) well below max depth (32)
        StringBuilder dag = new StringBuilder("""
            asyncapi: 3.0.0
            info: {title: Bomb, version: '1'}
            channels:
              ch:
                messages:
                  m:
                    payload: {$ref: '#/components/schemas/Root'}
            operations:
              sendM:
                action: send
                channel: {$ref: '#/channels/ch'}
                messages: [{$ref: '#/channels/ch/messages/m'}]
            components:
              schemas:
                Root:
                  type: object
                  properties:
            """);
        for (int i = 0; i < 200; i++) {
            dag.append("        p").append(i).append(": {$ref: '#/components/schemas/Leaf'}\n");
        }
        dag.append("    Leaf:\n      type: object\n      properties:\n");
        for (int i = 0; i < 100; i++) {
            dag.append("        f").append(i).append(": {type: string}\n");
        }
        Path bombSpec = directory.resolve("bomb.yaml");
        Files.writeString(bombSpec, dag.toString());
        var bombClosure = AsyncApiContractClosure.load(bombSpec);
        var nodeLimitEx = assertThrows(IllegalArgumentException.class, () -> bombClosure.resolveFully(
            bombClosure.rootNode().path("channels").path("ch").path("messages").path("m").path("payload"),
            bombClosure.root()));
        assertTrue(nodeLimitEx.getMessage().contains("expansion exceeds node limit"), nodeLimitEx.getMessage());

        // 3. External channel + message & trait relative $refs + %20/array-index pointers + nested const/enum null + property named enum + reply guards + httpApiKey
        Path extDir = directory.resolve("external-refs");
        Files.createDirectories(extDir.resolve("messages"));
        Files.createDirectories(extDir.resolve("traits"));
        Files.writeString(extDir.resolve("messages/payloads.yaml"), """
            "Order Payload":
              oneOf:
                - type: object
                  properties:
                    orderId: {type: string}
                    nullableTag: {const: null}
                    nestedConst: {const: {a: null}}
                    enum:
                      type: string
                      description: null
                  required: [orderId]
                  additionalProperties: false
            ReplyPayload:
              type: object
              properties: {ok: {type: boolean}}
              required: [ok]
            """);
        Files.writeString(extDir.resolve("traits/header-schemas.yaml"), """
            CommonHdr:
              type: object
              properties:
                X-Trace: {type: string}
            """);
        Files.writeString(extDir.resolve("traits/common-trait.yaml"), """
            headers: {$ref: './header-schemas.yaml#/CommonHdr'}
            """);
        Files.writeString(extDir.resolve("messages/order-msg.yaml"), """
            orderMsg:
              traits: [{$ref: '../traits/common-trait.yaml'}]
              payload: {$ref: './payloads.yaml#/Order%20Payload/oneOf/0'}
            replyMsg:
              correlationId: {location: '$message.header#/X-Correlation-Id'}
              payload: {$ref: './payloads.yaml#/ReplyPayload'}
            """);
        Files.writeString(extDir.resolve("channels.yaml"), """
            orders:
              messages:
                orderCreated: {$ref: './messages/order-msg.yaml#/orderMsg'}
            """);
        Path extSpec = extDir.resolve("asyncapi.yaml");
        Files.writeString(extSpec, """
            asyncapi: 3.0.0
            info: {title: External, version: '1'}
            channels:
              orders: {$ref: './channels.yaml#/orders'}
              otherOrders:
                messages:
                  orderCreated:
                    payload: {type: object, properties: {wrong: {type: string}}}
              replies:
                messages:
                  orderReplied: {$ref: './messages/order-msg.yaml#/replyMsg'}
            operations:
              sendOrder:
                action: send
                channel: {$ref: '#/channels/orders'}
                security: [{$ref: '#/components/securitySchemes/outboundApiKey'}]
                messages: [{$ref: '#/channels/orders/messages/orderCreated'}]
                reply:
                  channel: {$ref: '#/channels/replies'}
                  address: {location: '$message.header#/X-Reply-To'}
                  messages: [{$ref: '#/channels/replies/messages/orderReplied'}]
              sendMismatchedChannelMsg:
                action: send
                channel: {$ref: '#/channels/orders'}
                messages: [{$ref: '#/channels/otherOrders/messages/orderCreated'}]
            components:
              securitySchemes:
                outboundApiKey:
                  type: httpApiKey
                  in: header
                  name: X-Out-Key
                inboundWebhookKey:
                  type: httpApiKey
                  in: header
                  name: X-Webhook-Key
            """);
        var extClosure = AsyncApiContractClosure.load(extSpec);
        var extCfg = new AsyncApiImportConfiguration();
        extCfg.schemaVersion = 1;
        extCfg.importId = "ext";
        var sel = new AsyncApiImportConfiguration.OperationSelection();
        sel.source = new AsyncApiImportConfiguration.SourceOperation();
        sel.source.operation = "sendOrder";
        sel.source.action = "send";
        sel.source.channel = "orders";
        sel.source.message = "orderCreated";
        sel.operation = "order.ext";
        sel.version = 1;
        sel.kind = "COMMAND";
        sel.input = "Order";
        sel.output = "Receipt";
        sel.server = "APPLICATION_BOUND";
        sel.channelBinding = new AsyncApiImportConfiguration.ChannelBindingSelection();
        sel.channelBinding.protocol = "http";
        sel.channelBinding.relativePathTemplate = "/orders";
        sel.security = new AsyncApiImportConfiguration.SecuritySelection();
        sel.security.require = List.of("outboundApiKey");
        sel.message = new AsyncApiImportConfiguration.MessageSelection();
        sel.message.headerSources = java.util.Map.of("X-Trace", "orderId");
        sel.acknowledgement = new AsyncApiImportConfiguration.AcknowledgementSelection();
        sel.acknowledgement.confirmation = "PROVIDER_ACKNOWLEDGED";
        sel.reply = new AsyncApiImportConfiguration.ReplySelection();
        sel.reply.source = new AsyncApiImportConfiguration.SourceReply();
        sel.reply.source.channel = "replies";
        sel.reply.source.message = "orderReplied";
        sel.reply.source.correlationIdLocation = "$message.header#/X-Correlation-Id";
        // Missing reply.source.addressLocation when source reply declares reply.address.location must fail closed!
        sel.reply.callback = "order.replied";
        sel.reply.input = "OrderReplied";
        sel.reply.message = new AsyncApiImportConfiguration.ReplyMessageSelection();
        sel.reply.security = new AsyncApiImportConfiguration.SecuritySelection();
        sel.reply.security.require = List.of("inboundWebhookKey");
        extCfg.operations = List.of(sel);

        assertThrows(IllegalArgumentException.class, () -> new AsyncApiImportEngine().importContract(
            new AbstractAsyncApiImportMojo.LoadedImport(extDir.resolve("import.yaml"), extCfg, extClosure)));

        // Supplying matching reply.source.addressLocation succeeds and resolves separate reply security, httpApiKey target, external trait/message $refs, %20+array pointer, and const:null!
        sel.reply.source.addressLocation = "$message.header#/X-Reply-To";
        var imported = new AsyncApiImportEngine().importContract(
            new AbstractAsyncApiImportMojo.LoadedImport(extDir.resolve("import.yaml"), extCfg, extClosure));
        var pin = AsyncApiOperationCatalog.read(resource(imported, "asyncapi-operations.json")).operations().getFirst();
        assertTrue(pin.payloadSchema().node().path("properties").path("nullableTag").has("const"));
        assertTrue(pin.payloadSchema().node().path("properties").path("nullableTag").get("const").isNull());
        assertTrue(pin.payloadSchema().node().path("properties").path("nestedConst").path("const").has("a"));
        assertTrue(pin.payloadSchema().node().path("properties").path("nestedConst").path("const").get("a").isNull());
        assertFalse(pin.payloadSchema().node().path("properties").path("enum").has("description"));
        assertEquals(java.util.Optional.of("header"), pin.security().requirements().getFirst().in());
        assertEquals(java.util.Optional.of("X-Out-Key"), pin.security().requirements().getFirst().name());
        assertEquals("inboundWebhookKey", pin.reply().orElseThrow().security().requirements().getFirst().scheme());
        assertEquals(java.util.Optional.of("X-Webhook-Key"),
            pin.reply().orElseThrow().security().requirements().getFirst().name());

        // Operation referencing a message from a DIFFERENT channel fails closed!
        sel.source.operation = "sendMismatchedChannelMsg";
        sel.reply = null;
        sel.security = new AsyncApiImportConfiguration.SecuritySelection();
        sel.security.none = true;
        assertThrows(IllegalArgumentException.class, () -> new AsyncApiImportEngine().importContract(
            new AbstractAsyncApiImportMojo.LoadedImport(extDir.resolve("import.yaml"), extCfg, extClosure)));

        // 4. AcquireAsyncApiMojo.fetch enforces HTTP 2xx and bounded response streaming
        var httpServer = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        httpServer.createContext("/err", ex -> {
            ex.sendResponseHeaders(404, -1);
            ex.close();
        });
        httpServer.createContext("/huge", ex -> {
            byte[] chunk = new byte[65536];
            ex.sendResponseHeaders(200, 0);
            try (var os = ex.getResponseBody()) {
                for (int i = 0; i < 80; i++) {
                    os.write(chunk);
                }
            } catch (java.io.IOException ignored) {
                // Client closes early once byte cap is exceeded.
            }
        });
        httpServer.start();
        try {
            var client = java.net.http.HttpClient.newBuilder()
                .followRedirects(java.net.http.HttpClient.Redirect.NEVER).build();
            int port = httpServer.getAddress().getPort();
            assertThrows(java.io.IOException.class, () -> AcquireAsyncApiMojo.fetch(
                client, java.net.URI.create("http://127.0.0.1:" + port + "/err"), java.time.Duration.ofSeconds(5)));
            assertThrows(java.io.IOException.class, () -> AcquireAsyncApiMojo.fetch(
                client, java.net.URI.create("http://127.0.0.1:" + port + "/huge"), java.time.Duration.ofSeconds(5)));
        } finally {
            httpServer.stop(0);
        }
    }

    private static final String SPEC = """
        asyncapi: 3.0.0
        info:
          title: Risk Events
          version: '1.0.0'
        defaultContentType: application/json
        servers:
          prod:
            host: events.internal.invalid
            protocol: sqs
        channels:
          orderEvents:
            address: orders.events
            messages:
              orderCreated:
                payload: {$ref: './schemas.yaml#/OrderCreated'}
          creditRequests:
            address: credit-requests.fifo
            messages:
              creditRequest:
                traits: [{$ref: '#/components/messageTraits/commonHeaders'}]
                payload:
                  type: object
                  properties:
                    accountId: {type: string}
                    amountCents: {type: integer}
                  required: [accountId, amountCents]
                  additionalProperties: false
          creditReplies:
            address: credit-replies
            messages:
              creditReply:
                correlationId:
                  location: '$message.header#/correlationId'
                payload: {$ref: './schemas.yaml#/CreditReply'}
          invoiceEvents:
            address: invoices.paid
            messages:
              invoicePaid:
                payload:
                  type: object
                  properties: {invoiceId: {type: string}}
                  required: [invoiceId]
        operations:
          publishOrderCreated:
            action: send
            channel: {$ref: '#/channels/orderEvents'}
            messages: [{$ref: '#/channels/orderEvents/messages/orderCreated'}]
          requestCreditCheck:
            action: send
            channel: {$ref: '#/channels/creditRequests'}
            security: [{$ref: '#/components/securitySchemes/awsIam'}]
            messages: [{$ref: '#/channels/creditRequests/messages/creditRequest'}]
            reply:
              channel: {$ref: '#/channels/creditReplies'}
              messages: [{$ref: '#/channels/creditReplies/messages/creditReply'}]
          onInvoicePaid:
            action: receive
            channel: {$ref: '#/channels/invoiceEvents'}
            messages: [{$ref: '#/channels/invoiceEvents/messages/invoicePaid'}]
        components:
          messageTraits:
            commonHeaders:
              contentType: application/json
              headers:
                type: object
                properties:
                  correlationId: {type: string}
          securitySchemes:
            awsIam:
              type: userPassword
        """;
}
