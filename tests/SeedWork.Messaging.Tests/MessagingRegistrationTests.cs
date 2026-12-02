using System.Collections;
using System.Reflection;
using System.Reflection.Emit;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using SeedWork.Messaging.Kafka;
using SeedWork.Messaging.RabbitMQ;

namespace SeedWork.Messaging.Tests;

[Collection("Messaging")]
public sealed class MessagingRegistrationTests
{
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task HostedMessaging_ActivatesOnlyEnabledCapabilities(bool publish, bool consume)
    {
        var transport = new RecordingTransport("test");
        var services = new ServiceCollection()
            .AddMessagingConnections(b => b.AddConnection(transport.Name, _ => transport));
        if (publish)
            services.AddMessagePublishing(b => b.AddRoute<ConventionEvent>("send", transport.Name, "destination"));
        if (consume)
            services.AddMessageConsumers(b => b.AddConsumer<ConventionEvent, ConventionConsumer>("receive"));

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var hosted = Assert.Single(provider.GetServices<IHostedService>());
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            Assert.True(transport.Initialized);
            Assert.Equal(consume, scope.ServiceProvider.GetService<ConventionConsumer>() is not null);
            var publisher = provider.GetService<IMessagePublisher>();
            Assert.Equal(publish, publisher is not null);
            if (publisher is not null)
            {
                var message = new ConventionEvent("payload");
                await publisher.PublishAsync(message);
                var delivery = Assert.Single(transport.Deliveries);
                Assert.Equal("destination", delivery.Destination);
                Assert.Equal(message, JsonSerializer.Deserialize<ConventionEvent>(delivery.Message.Body,
                    new JsonSerializerOptions(JsonSerializerDefaults.Web)));
            }
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void ConnectionsCallback_RejectsConsumerRegistration()
    {
        var exception = Assert.Throws<InvalidOperationException>(() => new ServiceCollection()
            .AddMessagingConnections(b => b.AddRabbitMq<Orders>(r =>
                r.Consume<ConventionEvent, ConventionConsumer>("receive", "queue", "exchange"))));

        Assert.Contains("AddMessageConsumers", exception.Message);
    }

    [Fact]
    public void PublishingCallback_RejectsConsumerRegistration()
    {
        var services = new ServiceCollection().AddMessagingConnections(b => b.AddKafka<Events>(k => k.Configure(ConfigureKafka)));
        var exception = Assert.Throws<InvalidOperationException>(() => services.AddMessagePublishing(b =>
            b.Connection<Events, KafkaBuilder>().Consume<ConventionEvent, ConventionConsumer>("receive", "topic", "group")));

        Assert.Contains("AddMessageConsumers", exception.Message);
    }

    [Fact]
    public void ConsumerCallback_RejectsPublishingRouteRegistration()
    {
        var services = new ServiceCollection().AddMessagingConnections(b => b.AddRabbitMq<Orders>(r => r.Configure(ConfigureRabbit)));
        var exception = Assert.Throws<InvalidOperationException>(() => services.AddMessageConsumers(b =>
            b.Connection<Orders, RabbitMqBuilder>().Publish<ConventionEvent>("send", "exchange")));

        Assert.Contains("AddMessagePublishing", exception.Message);
    }

    [Fact]
    public void ConventionPublishing_RejectsUnknownConnectionMarker()
    {
        var services = new ServiceCollection()
            .AddMessagingConnections(bus => bus.AddRabbitMq<Orders>(rabbit => rabbit.Configure(ConfigureRabbit)));

        var exception = Assert.Throws<InvalidOperationException>(() => services.AddMessagePublishing(bus =>
            bus.Publish<Archive, ConventionEvent>()));

        Assert.Contains(nameof(Archive), exception.Message);
        Assert.Contains("not registered", exception.Message);
    }

    [Fact]
    public void ConventionPublishing_RejectsConsumerRegistrationPhase()
    {
        var services = new ServiceCollection()
            .AddMessagingConnections(bus => bus.AddKafka<Events>(kafka => kafka.Configure(ConfigureKafka)));

        var exception = Assert.Throws<InvalidOperationException>(() => services.AddMessageConsumers(bus =>
            bus.Publish<Events, ConventionEvent>()));

        Assert.Contains("AddMessagePublishing", exception.Message);
    }

    [Fact]
    public void ConventionPublishing_RejectsConnectionWithoutConventions()
    {
        var services = new ServiceCollection()
            .AddMessagingConnections(bus => bus.AddTypedConnection<Archive>(new object()));

        var exception = Assert.Throws<InvalidOperationException>(() => services.AddMessagePublishing(bus =>
            bus.Publish<Archive, ConventionEvent>()));

        Assert.Contains(nameof(Archive), exception.Message);
        Assert.Contains("does not support convention publishing", exception.Message);
    }

    [Fact]
    public async Task ConventionPublishing_UsesBrokerDefaultsAndKeepsRoutesSeparateByMarker()
    {
        var services = new ServiceCollection()
            .AddMessagingConnections(bus =>
            {
                bus.AddRabbitMq<Orders>(rabbit => rabbit.Configure(ConfigureRabbit));
                bus.AddKafka<Events>(kafka => kafka.Configure(ConfigureKafka));
            })
            .AddMessagePublishing(bus =>
            {
                bus.Publish<Orders, ConventionEvent>();
                bus.Publish<Events, ConventionEvent>();
            });
        await using var provider = services.BuildServiceProvider();
        var bus = provider.GetRequiredService<MessagingBuilder>();
        var routes = Assert.IsAssignableFrom<IDictionary>(Read(bus, "Routes"));
        var contract = typeof(ConventionEvent).FullName!;
        var rabbitRouteName = MessagingBuilder.ConventionRoute<Orders, ConventionEvent>();
        var kafkaRouteName = MessagingBuilder.ConventionRoute<Events, ConventionEvent>();

        Assert.Equal(2, routes.Count);
        Assert.Equal(new MessageRoute(typeof(Orders).AssemblyQualifiedName!, rabbitRouteName, typeof(ConventionEvent)),
            Assert.IsType<MessageRoute>(routes[rabbitRouteName]));
        Assert.Equal(new MessageRoute(typeof(Events).AssemblyQualifiedName!, contract, typeof(ConventionEvent)),
            Assert.IsType<MessageRoute>(routes[kafkaRouteName]));
        var rabbitRoutes = Assert.IsAssignableFrom<IDictionary>(Read(bus.Connection<Orders, RabbitMqBuilder>(), "Routes"));
        Assert.Equal(contract, Read(rabbitRoutes[rabbitRouteName]!, "Exchange"));
        Assert.Equal(contract, Read(rabbitRoutes[rabbitRouteName]!, "RoutingKey"));
        var kafkaTopics = Assert.IsAssignableFrom<IDictionary>(Read(bus.Connection<Events, KafkaBuilder>(), "Topics"));
        Assert.Equal(1, Read(kafkaTopics[contract]!, "Partitions"));
        Assert.Equal((short)1, Read(kafkaTopics[contract]!, "ReplicationFactor"));

        var publisher = provider.GetRequiredService<IMessagePublisher>();
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await publisher.PublishAsync(new ConventionEvent("payload")));
        Assert.Contains("Specify a route explicitly", exception.Message);
    }

    [Fact]
    public async Task PublishWithAmbiguousType_RequiresExplicitRouteAndUsesSelectedConnection()
    {
        var orders = new RecordingTransport("orders");
        var events = new RecordingTransport("events");
        await using var provider = new ServiceCollection()
            .AddMessagingConnections(b =>
            {
                b.AddConnection(orders.Name, _ => orders);
                b.AddConnection(events.Name, _ => events);
            })
            .AddMessagePublishing(b =>
            {
                b.AddRoute<ConventionEvent>("orders-route", orders.Name, "orders-destination");
                b.AddRoute<ConventionEvent>("events-route", events.Name, "events-destination");
            })
            .BuildServiceProvider();
        var publisher = provider.GetRequiredService<IMessagePublisher>();
        var message = new ConventionEvent("payload");
        await Assert.Single(provider.GetServices<IHostedService>()).StartAsync(CancellationToken.None);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await publisher.PublishAsync(message));
        Assert.Empty(orders.Deliveries);
        Assert.Empty(events.Deliveries);

        await publisher.PublishAsync("events-route", message);

        Assert.Empty(orders.Deliveries);
        Assert.Equal("events-destination", Assert.Single(events.Deliveries).Destination);
    }

    [Fact]
    public async Task TypedConnections_ResolveIndependentlyAndRejectDuplicateMarkers()
    {
        var services = new ServiceCollection().AddMessagingConnections(b =>
        {
            b.AddRabbitMq<Orders>(r => r.Configure(ConfigureRabbit));
            b.AddRabbitMq<Archive>(r => r.Configure(ConfigureRabbit));
            b.AddKafka<Events>(k => k.Configure(ConfigureKafka));
        });
        await using var provider = services.BuildServiceProvider();
        var transports = provider.GetServices<IMessageTransport>().ToArray();
        Assert.Equal(3, transports.Length);
        Assert.Equal(3, transports.Select(t => t.Name).Distinct().Count());
        Assert.Throws<ArgumentException>(() => new ServiceCollection().AddMessagingConnections(b =>
        {
            b.AddRabbitMq<Orders>(r => r.Configure(ConfigureRabbit));
            b.AddKafka<Orders>(k => k.Configure(ConfigureKafka));
        }));
    }

    [Fact]
    public async Task RabbitConvention_MatchesPublisherExchangeAndUsesSeparateQueuesPerService()
    {
        var consumerType = CreateIsolatedConsumer();
        RabbitMqBuilder? publishBuilder = null;
        var publishers = new ServiceCollection()
            .AddMessagingConnections(b => b.AddRabbitMq<Orders>(r =>
            {
                r.Configure(ConfigureRabbit);
                publishBuilder = r;
            }))
            .AddMessagePublishing(b => b.Publish<Orders, ConventionEvent>());
        await using var publisherProvider = publishers.BuildServiceProvider();
        Assert.Single(publisherProvider.GetServices<IMessageTransport>());
        Assert.Empty(Assert.IsAssignableFrom<IEnumerable>(Read(publishBuilder!, "Endpoints")).Cast<object>());

        var contract = typeof(ConventionEvent).FullName!;
        var exchanges = Assert.IsAssignableFrom<IDictionary>(Read(publishBuilder!, "Exchanges"));
        Assert.True(exchanges.Contains(contract));
        var first = RabbitSubscription(consumerType, "billing");
        var replica = RabbitSubscription(consumerType, "billing");
        var second = RabbitSubscription(consumerType, "audit");
        Assert.Equal(contract, first.Exchange);
        Assert.Equal(contract, first.BindingKey);
        Assert.Equal(first, replica);
        Assert.Equal(contract, second.Exchange);
        Assert.NotEqual(first.Queue, second.Queue);
    }

    [Fact]
    public async Task KafkaConvention_MatchesPublisherTopicAndUsesSeparateGroupsPerService()
    {
        var consumerType = CreateIsolatedConsumer();
        KafkaBuilder? publishBuilder = null;
        var publishers = new ServiceCollection()
            .AddMessagingConnections(b => b.AddKafka<Events>(k =>
            {
                k.Configure(ConfigureKafka);
                publishBuilder = k;
            }))
            .AddMessagePublishing(b => b.Connection<Events, KafkaBuilder>().Publish<ConventionEvent>(2, 1));
        await using var publisherProvider = publishers.BuildServiceProvider();
        Assert.Single(publisherProvider.GetServices<IMessageTransport>());
        Assert.Empty(Assert.IsAssignableFrom<IEnumerable>(Read(publishBuilder!, "Endpoints")).Cast<object>());

        var contract = typeof(ConventionEvent).FullName!;
        var topics = Assert.IsAssignableFrom<IDictionary>(Read(publishBuilder!, "Topics"));
        Assert.True(topics.Contains(contract));
        var first = KafkaSubscription(consumerType, "billing");
        var replica = KafkaSubscription(consumerType, "billing");
        var second = KafkaSubscription(consumerType, "audit");
        Assert.Equal(contract, first.Topic);
        Assert.Equal(first, replica);
        Assert.Equal(contract, second.Topic);
        Assert.NotEqual(first.Group, second.Group);
    }

    [Fact]
    public async Task KafkaConvention_UsesDifferentGroupsForTwoHandlersOfOneEvent()
    {
        var first = CreateIsolatedConsumer(includeSecond: true);
        KafkaBuilder? builder = null;
        var services = new ServiceCollection()
            .AddMessagingConnections(b => b.AddKafka<Events>(k =>
            {
                k.Configure(ConfigureKafka);
                builder = k;
            }))
            .AddMessageConsumers(b => b.Connection<Events, KafkaBuilder>().AddConsumersByConvention(first.Assembly, "billing"));
        await using var provider = services.BuildServiceProvider();
        Assert.Single(provider.GetServices<IMessageTransport>());
        var endpoints = Assert.IsAssignableFrom<IEnumerable>(Read(builder!, "Endpoints")).Cast<object>().ToArray();

        Assert.Equal(2, endpoints.Length);
        Assert.All(endpoints, endpoint => Assert.Equal(typeof(ConventionEvent).FullName, Read(endpoint, "Topic")));
        Assert.NotEqual(Read(endpoints[0], "Group"), Read(endpoints[1], "Group"));
    }

    [Fact]
    public async Task KafkaConvention_AcceptsNestedMessageTypes()
    {
        var services = new ServiceCollection()
            .AddMessagingConnections(b => b.AddKafka<Events>(k => k.Configure(ConfigureKafka)))
            .AddMessagePublishing(b => b.Connection<Events, KafkaBuilder>().Publish<NestedEvent>());
        await using var provider = services.BuildServiceProvider();
        Assert.Single(provider.GetServices<IMessageTransport>());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GenericContracts_RequireExplicitRoutesAndSubscriptions(bool kafka)
    {
        var fixture = CreateIsolatedConsumer(consumerBase: typeof(ConventionEnvelopeConsumer));
        var services = new ServiceCollection()
            .AddMessagingConnections(bus =>
            {
                if (kafka) bus.AddKafka<Events>(k => k.Configure(ConfigureKafka));
                else bus.AddRabbitMq<Orders>(r => r.Configure(ConfigureRabbit));
            });
        var publishError = Assert.Throws<InvalidOperationException>(() => services.AddMessagePublishing(bus =>
        {
            if (kafka) bus.Connection<Events, KafkaBuilder>().Publish<ConventionEnvelope<ConventionEvent>>();
            else bus.Connection<Orders, RabbitMqBuilder>().Publish<ConventionEnvelope<ConventionEvent>>();
        }));
        var consumerError = Assert.Throws<InvalidOperationException>(() => services.AddMessageConsumers(bus =>
        {
            if (kafka) bus.Connection<Events, KafkaBuilder>().AddConsumersByConvention(fixture.Assembly, "billing");
            else bus.Connection<Orders, RabbitMqBuilder>().AddConsumersByConvention(fixture.Assembly, "billing");
        }));
        Assert.Contains("explicit", publishError.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("explicit", consumerError.Message, StringComparison.OrdinalIgnoreCase);

        services.AddMessagePublishing(bus =>
        {
            if (kafka) bus.Connection<Events, KafkaBuilder>().Topic("envelopes", 1, 1)
                .Publish<ConventionEnvelope<ConventionEvent>>("send", "envelopes");
            else bus.Connection<Orders, RabbitMqBuilder>().Exchange("envelopes")
                .Publish<ConventionEnvelope<ConventionEvent>>("send", "envelopes");
        });
        services.AddMessageConsumers(bus =>
        {
            if (kafka) bus.Connection<Events, KafkaBuilder>()
                .Consume<ConventionEnvelope<ConventionEvent>, ConventionEnvelopeConsumer>("receive", "envelopes", "billing");
            else bus.Connection<Orders, RabbitMqBuilder>()
                .Consume<ConventionEnvelope<ConventionEvent>, ConventionEnvelopeConsumer>("receive", "envelopes-q", "envelopes");
        });
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        Assert.IsType<ConventionEnvelopeConsumer>(scope.ServiceProvider.GetRequiredService<ConventionEnvelopeConsumer>());
        Assert.NotNull(provider.GetService<IMessagePublisher>());
    }

    [Theory]
    [InlineData(false, "Exchange")]
    [InlineData(true, "Topic")]
    public async Task FilteredConventionScanning_CoexistsWithExplicitConsumerFromSameAssembly(bool kafka, string destinationProperty)
    {
        var assembly = typeof(ConventionConsumer).Assembly;
        static bool SelectInternal(Type consumer) => consumer == typeof(ConventionConsumer);
        object? builder = null;
        var services = new ServiceCollection()
            .AddMessagingConnections(bus =>
            {
                if (kafka) bus.AddKafka<Events>(k => { k.Configure(ConfigureKafka); builder = k; });
                else bus.AddRabbitMq<Orders>(r => { r.Configure(ConfigureRabbit); builder = r; });
            })
            .AddMessageConsumers(bus =>
            {
                if (kafka) bus.Connection<Events, KafkaBuilder>()
                    .Topic("external", 1, 1)
                    .Consume<ConventionEvent, ExternalConventionConsumer>("external", "external", "external")
                    .AddConsumersByConvention(assembly, "billing", consumerFilter: SelectInternal);
                else bus.Connection<Orders, RabbitMqBuilder>()
                    .Exchange("external")
                    .Consume<ConventionEvent, ExternalConventionConsumer>("external", "external-q", "external")
                    .AddConsumersByConvention(assembly, "billing", consumerFilter: SelectInternal);
            });
        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        Assert.IsType<ConventionConsumer>(scope.ServiceProvider.GetRequiredService<ConventionConsumer>());
        Assert.IsType<ExternalConventionConsumer>(scope.ServiceProvider.GetRequiredService<ExternalConventionConsumer>());
        Assert.Null(scope.ServiceProvider.GetService<ConventionEnvelopeConsumer>());
        var destinations = Assert.IsAssignableFrom<IEnumerable>(Read(builder!, "Endpoints")).Cast<object>()
            .Select(endpoint => (string)Read(endpoint, destinationProperty));
        Assert.Equal(new[] { typeof(ConventionEvent).FullName, "external" }.Order(StringComparer.Ordinal),
            destinations.Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task RabbitTopology_ValidateOnlyRequiresManagementUriForExplicitTopologyAtStartup()
    {
        var services = new ServiceCollection()
            .AddMessagingConnections(b => b.AddRabbitMq<Orders>(r => r.Configure(o =>
            {
                ConfigureRabbit(o);
                o.Topology = TopologyMode.ValidateOnly;
            }).Exchange("validate-this-exchange")));
        await using var provider = services.BuildServiceProvider();
        var hosted = Assert.Single(provider.GetServices<IHostedService>());
        var exception = await Assert.ThrowsAsync<ArgumentException>(() => hosted.StartAsync(CancellationToken.None));
        Assert.Contains("ManagementUri", exception.Message);
    }

    [Fact]
    public async Task UnusedBrokerConnections_AllowStartupWithoutConnectionSettings()
    {
        await using var provider = new ServiceCollection()
            .AddMessagingConnections(b =>
            {
                b.AddRabbitMq<Orders>(_ => { });
                b.AddKafka<Events>(_ => { });
            })
            .BuildServiceProvider();
        var hosted = Assert.Single(provider.GetServices<IHostedService>());
        await hosted.StartAsync(CancellationToken.None);
        await hosted.StopAsync(CancellationToken.None);
    }

    [Theory]
    [InlineData(false, "billing")]
    [InlineData(true, "billing-override")]
    public async Task ConventionConsumers_ShareServiceIdAcrossConnectionsAndKeepExplicitOverrides(
        bool useOverride,
        string expectedServiceId)
    {
        var consumer = CreateIsolatedConsumer(includeSecond: true);
        bool Filter(Type type) => type == consumer;
        var services = new ServiceCollection()
            .AddMessagingConnections(bus =>
            {
                bus.UseServiceId("billing");
                bus.AddRabbitMq<Orders>(rabbit => rabbit.Configure(ConfigureRabbit));
                bus.AddKafka<Events>(kafka => kafka.Configure(ConfigureKafka));
            })
            .AddMessageConsumers(bus =>
            {
                var rabbit = bus.Connection<Orders, RabbitMqBuilder>();
                var kafka = bus.Connection<Events, KafkaBuilder>();
                if (useOverride)
                {
                    rabbit.AddConsumersByConvention(consumer.Assembly, expectedServiceId, consumerFilter: Filter);
                    kafka.AddConsumersByConvention(consumer.Assembly, expectedServiceId, 2, 1, consumerFilter: Filter);
                }
                else
                {
                    rabbit.AddConsumersByConvention(consumer.Assembly, consumerFilter: Filter);
                    kafka.AddConsumersByConvention(consumer.Assembly, partitions: 2, consumerFilter: Filter);
                }
            });

        await using var provider = services.BuildServiceProvider();
        var bus = provider.GetRequiredService<MessagingBuilder>();
        var rabbitEndpoint = Endpoint(bus.Connection<Orders, RabbitMqBuilder>());
        var kafka = bus.Connection<Events, KafkaBuilder>();
        var kafkaEndpoint = Endpoint(kafka);
        var contract = typeof(ConventionEvent).FullName!;
        var consumerName = consumer.FullName!;

        Assert.Equal(contract, Read(rabbitEndpoint, "Exchange"));
        Assert.Equal(contract, Read(rabbitEndpoint, "BindingKey"));
        Assert.Equal($"{expectedServiceId}.{consumerName.Length}.{consumerName}.{contract}", Read(rabbitEndpoint, "Queue"));
        Assert.Equal(contract, Read(kafkaEndpoint, "Topic"));
        Assert.Equal($"{expectedServiceId}.{consumerName}", Read(kafkaEndpoint, "Group"));
        var kafkaTopics = Assert.IsAssignableFrom<IDictionary>(Read(kafka, "Topics"));
        Assert.Equal(2, Read(kafkaTopics[contract]!, "Partitions"));
        Assert.Equal((short)1, Read(kafkaTopics[contract]!, "ReplicationFactor"));
        using var scope = provider.CreateScope();
        Assert.IsType(consumer, scope.ServiceProvider.GetRequiredService(consumer));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ConventionConsumers_ReportMissingSharedServiceId(bool kafka)
    {
        var consumer = CreateIsolatedConsumer();
        var services = new ServiceCollection().AddMessagingConnections(bus =>
        {
            bus.AddRabbitMq<Orders>(rabbit => rabbit.Configure(ConfigureRabbit));
            bus.AddKafka<Events>(builder => builder.Configure(ConfigureKafka));
        });

        var exception = Assert.Throws<InvalidOperationException>(() => services.AddMessageConsumers(bus =>
        {
            if (kafka) bus.Connection<Events, KafkaBuilder>().AddConsumersByConvention(consumer.Assembly);
            else bus.Connection<Orders, RabbitMqBuilder>().AddConsumersByConvention(consumer.Assembly);
        }));

        Assert.Contains("UseServiceId", exception.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ConventionConsumers_RejectWrongPhaseBeforeCheckingServiceId(bool kafka)
    {
        var consumer = CreateIsolatedConsumer();
        var services = new ServiceCollection().AddMessagingConnections(bus =>
        {
            bus.AddRabbitMq<Orders>(rabbit => rabbit.Configure(ConfigureRabbit));
            bus.AddKafka<Events>(builder => builder.Configure(ConfigureKafka));
        });

        var exception = Assert.Throws<InvalidOperationException>(() => services.AddMessagePublishing(bus =>
        {
            if (kafka) bus.Connection<Events, KafkaBuilder>().AddConsumersByConvention(consumer.Assembly);
            else bus.Connection<Orders, RabbitMqBuilder>().AddConsumersByConvention(consumer.Assembly);
        }));

        Assert.Contains("AddMessageConsumers", exception.Message);
        Assert.DoesNotContain("UseServiceId", exception.Message);
    }

    [Fact]
    public void SharedServiceId_OnlyAllowsConnectionRegistrationPhase()
    {
        MessagingBuilder? messaging = null;
        var services = new ServiceCollection().AddMessagingConnections(bus => messaging = bus);

        var afterConnections = Assert.Throws<InvalidOperationException>(() => messaging!.UseServiceId("billing"));
        var inPublishing = Assert.Throws<InvalidOperationException>(() =>
            services.AddMessagePublishing(bus => bus.UseServiceId("billing")));
        var inConsumers = Assert.Throws<InvalidOperationException>(() =>
            services.AddMessageConsumers(bus => bus.UseServiceId("billing")));

        Assert.Contains("AddMessagingConnections", afterConnections.Message);
        Assert.Contains("AddMessagingConnections", inPublishing.Message);
        Assert.Contains("AddMessagingConnections", inConsumers.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NestedMessagingRegistration_RestoresConnectionsPhaseAfterSuccessAndFailure(bool fail)
    {
        var consumer = CreateIsolatedConsumer();
        var services = new ServiceCollection();
        services.AddMessagingConnections(bus =>
        {
            bus.AddRabbitMq<Orders>(rabbit => rabbit.Configure(ConfigureRabbit));
            if (fail)
            {
                var failure = new InvalidOperationException("Failed to configure consumers.");
                var actual = Assert.Throws<InvalidOperationException>(() => services.AddMessageConsumers(_ => throw failure));
                Assert.Same(failure, actual);
            }
            else
            {
                services.AddMessagePublishing(publishing => publishing.Publish<Orders, ConventionEvent>());
            }
            bus.UseServiceId("billing");
        });

        services.AddMessageConsumers(bus => bus.Connection<Orders, RabbitMqBuilder>()
            .AddConsumersByConvention(consumer.Assembly));

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        Assert.IsType(consumer, scope.ServiceProvider.GetRequiredService(consumer));
    }

    [Theory]
    [InlineData("  ")]
    [InlineData("billing.api")]
    public void SharedServiceId_RejectsInvalidValues(string serviceId)
    {
        Assert.Throws<ArgumentException>("serviceId", () => new ServiceCollection()
            .AddMessagingConnections(bus => bus.UseServiceId(serviceId)));
    }

    [Fact]
    public void SharedServiceId_RejectsChangingConfiguredValue()
    {
        Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddMessagingConnections(bus =>
        {
            bus.UseServiceId("billing");
            bus.UseServiceId("notifications");
        }));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConventionAssemblyRegistration_PrefersConnectionServiceIdAndFallsBackToSharedId(bool configureSharedId)
    {
        var consumer = CreateIsolatedConsumer();
        var services = new ServiceCollection()
            .AddMessagingConnections(bus =>
            {
                if (configureSharedId) bus.UseServiceId("billing");
                bus.AddRabbitMq<Orders>(rabbit =>
                {
                    rabbit.Configure(ConfigureRabbit);
                    rabbit.UseServiceId("rabbit-billing");
                });
                bus.AddRabbitMq<Archive>(rabbit => rabbit.Configure(ConfigureRabbit));
                bus.AddKafka<Events>(kafka =>
                {
                    kafka.Configure(ConfigureKafka);
                    kafka.UseServiceId("kafka-billing");
                });
            })
            .AddMessageConsumers(bus =>
            {
                bus.AddConsumersFromAssembliesByConvention<Orders>([consumer.Assembly]);
                bus.AddConsumersFromAssembliesByConvention<Events>([consumer.Assembly]);
                if (configureSharedId) bus.AddConsumersFromAssembliesByConvention<Archive>([consumer.Assembly]);
            });

        await using var provider = services.BuildServiceProvider();
        var bus = provider.GetRequiredService<MessagingBuilder>();
        var rabbit = Endpoint(bus.Connection<Orders, RabbitMqBuilder>());
        var kafka = bus.Connection<Events, KafkaBuilder>();
        var kafkaEndpoint = Endpoint(kafka);
        var contract = typeof(ConventionEvent).FullName!;
        var consumerName = consumer.FullName!;
        var suffix = $"{consumerName.Length}.{consumerName}.{contract}";

        Assert.Equal($"rabbit-billing.{suffix}", Read(rabbit, "Queue"));
        Assert.Equal(contract, Read(rabbit, "Exchange"));
        Assert.Equal(contract, Read(rabbit, "BindingKey"));
        Assert.Equal($"kafka-billing.{consumerName}", Read(kafkaEndpoint, "Group"));
        Assert.Equal(contract, Read(kafkaEndpoint, "Topic"));
        var topic = Assert.IsAssignableFrom<IDictionary>(Read(kafka, "Topics"))[contract]!;
        Assert.Equal(1, Read(topic, "Partitions"));
        Assert.Equal((short)1, Read(topic, "ReplicationFactor"));
        if (configureSharedId)
            Assert.Equal($"billing.{suffix}", Read(Endpoint(bus.Connection<Archive, RabbitMqBuilder>()), "Queue"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ConventionAssemblyRegistration_ScansDistinctAssembliesOnceAndAppliesFilter(bool kafka)
    {
        var first = CreateIsolatedConsumer(includeSecond: true);
        var second = CreateIsolatedConsumer(consumerName: "IndependentConsumer");
        var excluded = first.Assembly.GetType("OtherConsumer", throwOnError: true)!;
        var inspected = new List<Type>();
        bool Include(Type type)
        {
            inspected.Add(type);
            return type != excluded;
        }

        var services = new ServiceCollection()
            .AddMessagingConnections(bus =>
            {
                bus.UseServiceId("billing");
                if (kafka) bus.AddKafka<Events>(connection => connection.Configure(ConfigureKafka));
                else bus.AddRabbitMq<Orders>(connection => connection.Configure(ConfigureRabbit));
            })
            .AddMessageConsumers(bus =>
            {
                var assemblies = new[] { first.Assembly, second.Assembly, first.Assembly };
                if (kafka) bus.AddConsumersFromAssembliesByConvention<Events>(assemblies, consumerFilter: Include);
                else bus.AddConsumersFromAssembliesByConvention<Orders>(assemblies, consumerFilter: Include);
            });

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        Assert.Equal(3, inspected.Count);
        Assert.Contains(first, inspected);
        Assert.Contains(second, inspected);
        Assert.Contains(excluded, inspected);
        Assert.IsType(first, scope.ServiceProvider.GetRequiredService(first));
        Assert.IsType(second, scope.ServiceProvider.GetRequiredService(second));
        Assert.Null(scope.ServiceProvider.GetService(excluded));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ConventionAssemblyRegistration_RejectsConflictingEndpointsFromDistinctAssemblies(bool kafka)
    {
        var first = CreateIsolatedConsumer();
        var second = CreateIsolatedConsumer();
        var services = new ServiceCollection().AddMessagingConnections(bus =>
        {
            bus.UseServiceId("billing");
            if (kafka) bus.AddKafka<Events>(connection => connection.Configure(ConfigureKafka));
            else bus.AddRabbitMq<Orders>(connection => connection.Configure(ConfigureRabbit));
        });

        var error = Assert.Throws<ArgumentException>(() => services.AddMessageConsumers(bus =>
        {
            if (kafka) bus.AddConsumersFromAssembliesByConvention<Events>([first.Assembly, second.Assembly]);
            else bus.AddConsumersFromAssembliesByConvention<Orders>([first.Assembly, second.Assembly]);
        }));

        Assert.Contains("Duplicate endpoint", error.Message);
        Assert.Contains("DiscoveredConsumer", error.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ConventionAssemblyRegistration_ReportsMissingIdAndChecksPhaseFirst(bool kafka)
    {
        var consumer = CreateIsolatedConsumer();
        var services = new ServiceCollection().AddMessagingConnections(bus =>
        {
            if (kafka) bus.AddKafka<Events>(connection => connection.Configure(ConfigureKafka));
            else bus.AddRabbitMq<Orders>(connection => connection.Configure(ConfigureRabbit));
        });
        void Register(MessagingBuilder bus)
        {
            if (kafka) bus.AddConsumersFromAssembliesByConvention<Events>([consumer.Assembly]);
            else bus.AddConsumersFromAssembliesByConvention<Orders>([consumer.Assembly]);
        }

        var phaseError = Assert.Throws<InvalidOperationException>(() => services.AddMessagePublishing(Register));
        var idError = Assert.Throws<InvalidOperationException>(() => services.AddMessageConsumers(Register));

        Assert.Contains("AddMessageConsumers", phaseError.Message);
        Assert.Contains("UseServiceId", idError.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ConnectionServiceId_OnlyAllowsConnectionRegistrationPhase(bool kafka)
    {
        var services = new ServiceCollection().AddMessagingConnections(bus =>
        {
            if (kafka) bus.AddKafka<Events>(connection => connection.Configure(ConfigureKafka));
            else bus.AddRabbitMq<Orders>(connection => connection.Configure(ConfigureRabbit));
        });
        void SetServiceId(MessagingBuilder bus)
        {
            if (kafka) bus.Connection<Events, KafkaBuilder>().UseServiceId("billing");
            else bus.Connection<Orders, RabbitMqBuilder>().UseServiceId("billing");
        }

        var inPublishing = Assert.Throws<InvalidOperationException>(() => services.AddMessagePublishing(SetServiceId));
        var inConsumers = Assert.Throws<InvalidOperationException>(() => services.AddMessageConsumers(SetServiceId));

        Assert.Contains("AddMessagingConnections", inPublishing.Message);
        Assert.Contains("AddMessagingConnections", inConsumers.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ConnectionServiceId_CannotOverrideSharedIdAfterNestedConventionScan(bool kafka)
    {
        var consumer = CreateIsolatedConsumer();
        var services = new ServiceCollection();
        services.AddMessagingConnections(bus =>
        {
            bus.UseServiceId("billing");
            if (kafka) bus.AddKafka<Events>(connection => connection.Configure(ConfigureKafka));
            else bus.AddRabbitMq<Orders>(connection => connection.Configure(ConfigureRabbit));

            services.AddMessageConsumers(consumers =>
            {
                if (kafka) consumers.AddConsumersFromAssembliesByConvention<Events>([consumer.Assembly]);
                else consumers.AddConsumersFromAssembliesByConvention<Orders>([consumer.Assembly]);
            });

            var error = Assert.Throws<InvalidOperationException>(() =>
            {
                if (kafka) bus.Connection<Events, KafkaBuilder>().UseServiceId("override-billing");
                else bus.Connection<Orders, RabbitMqBuilder>().UseServiceId("override-billing");
            });
            Assert.Contains("consumers have been registered", error.Message);
        });
    }

    private static (string Exchange, string BindingKey, string Queue) RabbitSubscription(Type consumer, string service)
    {
        RabbitMqBuilder? builder = null;
        var services = new ServiceCollection()
            .AddMessagingConnections(b => b.AddRabbitMq<Orders>(r =>
            {
                r.Configure(ConfigureRabbit);
                builder = r;
            }))
            .AddMessageConsumers(b => b.Connection<Orders, RabbitMqBuilder>().AddConsumersByConvention(consumer.Assembly, service));
        Assert.Single(services, descriptor => descriptor.ServiceType == consumer && descriptor.Lifetime == ServiceLifetime.Scoped);
        var endpoint = Endpoint(builder!);
        return ((string)Read(endpoint, "Exchange"), (string)Read(endpoint, "BindingKey"), (string)Read(endpoint, "Queue"));
    }

    private static (string Topic, string Group) KafkaSubscription(Type consumer, string service)
    {
        KafkaBuilder? builder = null;
        var services = new ServiceCollection()
            .AddMessagingConnections(b => b.AddKafka<Events>(k =>
            {
                k.Configure(ConfigureKafka);
                builder = k;
            }))
            .AddMessageConsumers(b => b.Connection<Events, KafkaBuilder>().AddConsumersByConvention(consumer.Assembly, service, 2, 1));
        Assert.Single(services, descriptor => descriptor.ServiceType == consumer && descriptor.Lifetime == ServiceLifetime.Scoped);
        var endpoint = Endpoint(builder!);
        return ((string)Read(endpoint, "Topic"), (string)Read(endpoint, "Group"));
    }

    private static object Endpoint(object builder) => Assert.Single(Assert.IsAssignableFrom<IEnumerable>(Read(builder, "Endpoints")).Cast<object>());

    private static object Read(object target, string property) =>
        target.GetType().GetProperty(property, BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)!.GetValue(target)!;

    private static Type CreateIsolatedConsumer(
        bool includeSecond = false,
        Type? consumerBase = null,
        string consumerName = "DiscoveredConsumer")
    {
        var assembly = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName("ConventionFixture"), AssemblyBuilderAccess.Run);
        var module = assembly.DefineDynamicModule("Main");
        var first = module.DefineType(consumerName, TypeAttributes.Public, consumerBase ?? typeof(ConventionConsumer)).CreateType()!;
        if (includeSecond)
            module.DefineType("OtherConsumer", TypeAttributes.Public, typeof(ConventionConsumer)).CreateType();
        return first;
    }

    private static void ConfigureRabbit(RabbitMqOptions options)
    {
        options.Connection = new RabbitMqUriConnectionSettings(new Uri("amqp://guest:guest@localhost/"));
        options.Topology = TopologyMode.CreateMissing;
    }

    private static void ConfigureKafka(KafkaOptions options)
    {
        options.Connection = new KafkaConnectionSettings { BootstrapServers = "localhost:9092" };
        options.Topology = TopologyMode.CreateMissing;
    }

    private sealed class Orders : IMessagingConnection;
    private sealed class Archive : IMessagingConnection;
    private sealed class Events : IMessagingConnection;
    private sealed record NestedEvent(string Value);

    private sealed class RecordingTransport(string name) : IMessageTransport
    {
        public string Name { get; } = name;
        public bool Initialized { get; private set; }
        public List<(string Destination, TransportMessage Message)> Deliveries { get; } = [];

        public Task InitializeAsync(CancellationToken cancellationToken)
        {
            Initialized = true;
            return Task.CompletedTask;
        }

        public async Task RunAsync(CancellationToken cancellationToken)
        {
            Assert.True(Initialized);
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }

        public Task PublishAsync(string destination, TransportMessage message, CancellationToken cancellationToken)
        {
            Assert.True(Initialized);
            Deliveries.Add((destination, message));
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}

public sealed record ConventionEvent(string Value);

public class ConventionConsumer : IConsumer<ConventionEvent>
{
    public Task ConsumeAsync(MessageContext<ConventionEvent> context, CancellationToken cancellationToken) => Task.CompletedTask;
}

public sealed class ExternalConventionConsumer : ConventionConsumer;

public sealed record ConventionEnvelope<T>(T Value);

public class ConventionEnvelopeConsumer : IConsumer<ConventionEnvelope<ConventionEvent>>
{
    public Task ConsumeAsync(MessageContext<ConventionEnvelope<ConventionEvent>> context, CancellationToken cancellationToken) => Task.CompletedTask;
}
