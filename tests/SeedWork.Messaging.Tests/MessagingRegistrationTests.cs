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
            .AddMessagePublishing(b => b.Connection<Orders, RabbitMqBuilder>().Publish<ConventionEvent>());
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

    private static Type CreateIsolatedConsumer(bool includeSecond = false, Type? consumerBase = null)
    {
        var assembly = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName("ConventionFixture"), AssemblyBuilderAccess.Run);
        var module = assembly.DefineDynamicModule("Main");
        var first = module.DefineType("DiscoveredConsumer", TypeAttributes.Public, consumerBase ?? typeof(ConventionConsumer)).CreateType()!;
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
