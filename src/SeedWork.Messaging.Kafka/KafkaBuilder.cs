using System.Reflection;
using System.Diagnostics.CodeAnalysis;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace SeedWork.Messaging.Kafka;

/// <summary>Настройки одного подключения Kafka.</summary>
public sealed class KafkaOptions
{
    /// <summary>Адрес брокеров и параметры защиты; обязательны для подключения.</summary>
    public KafkaConnectionSettings? Connection { get; set; }
    /// <summary>Проверка существующих topics либо создание недостающих при запуске.</summary>
    public TopologyMode Topology { get; set; } = TopologyMode.ValidateOnly;
    /// <summary>Значения по умолчанию для потребителей этого подключения.</summary>
    public KafkaConsumerDefaults ConsumerDefaults { get; } = new();
}

/// <summary>Общие настройки потребителей одного подключения Kafka.</summary>
public sealed class KafkaConsumerDefaults
{
    /// <summary>Consumer group по умолчанию; может быть переопределена подпиской.</summary>
    public string? Group { get; set; }
    /// <summary>Политика повторов по умолчанию; каждый потребитель получает её копию.</summary>
    public RetryOptions Retry { get; set; } = RetryOptions.NoRetry();
}

internal sealed record KafkaTopic(string Name, int Partitions, short ReplicationFactor);
internal sealed record KafkaEndpoint(string Name, string Topic, string Group,
    Func<TransportMessage, ConsumerDispatcher, CancellationToken, Task<ConsumerFailure?>> Dispatch);

/// <summary>Описывает topics, маршруты публикации и consumer groups одного подключения Kafka.</summary>
public sealed class KafkaBuilder : IConventionPublisherConfiguration, IConventionConsumerConfiguration
{
    internal KafkaOptions Options { get; } = new();
    internal Dictionary<string, string>? ClientProperties { get; private set; }
    internal Dictionary<string, KafkaTopic> Topics { get; } = new(StringComparer.Ordinal);
    internal List<KafkaEndpoint> Endpoints { get; } = [];
    private readonly List<KafkaConsumerOptions> _consumerTopology = [];
    private string? _serviceId;
    private bool _conventionConfigured;
    private readonly MessagingBuilder _messaging;
    private readonly string _name;
    private readonly HashSet<(Type Consumer, Type Message)> _registeredConsumers = [];
    private readonly HashSet<(Type Consumer, Type Message)> _scannedConsumers = [];
    private readonly HashSet<(Type Consumer, Type Message)> _conventionConsumers = [];
    private readonly HashSet<string> _routeTopics = new(StringComparer.Ordinal);
    internal bool HasPublishRoutes => _routeTopics.Count != 0;
    internal KafkaBuilder(MessagingBuilder messaging, string name) => (_messaging, _name) = (messaging, name);

    /// <summary>Задаёт идентификатор сервиса для подписок этого подключения.</summary>
    public KafkaBuilder UseServiceId(string serviceId)
    {
        _messaging.EnsureConnectionRegistrationPhase();
        ConsumerDiscovery.ValidateServiceId(serviceId);
        if (_serviceId is not null || _conventionConfigured) throw new InvalidOperationException("Connection service ID is already configured or consumers have been registered.");
        _serviceId = serviceId;
        return this;
    }

    [RequiresUnreferencedCode("Consumer scanning requires untrimmed types.")]
    [RequiresDynamicCode("Consumer scanning closes generic methods at runtime.")]
    void IConventionConsumerConfiguration.AddConsumersByConvention(Assembly assembly, Func<Type, bool>? consumerFilter)
        => AddConsumersByConvention(assembly, consumerFilter: consumerFilter);
    /// <summary>Задаёт параметры клиентов Kafka и режим управления топологией.</summary>
    public KafkaBuilder Configure(Action<KafkaOptions> configure) { configure(Options); return this; }
    /// <summary>Описывает topic с ожидаемым числом партиций и реплик; существующие параметры автоматически не меняются.</summary>
    public KafkaBuilder Topic(string name, int partitions, short replicationFactor)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (partitions <= 0 || replicationFactor <= 0) throw new ArgumentOutOfRangeException(nameof(partitions));
        var topic = new KafkaTopic(name, partitions, replicationFactor);
        if (!Topics.TryAdd(name, topic) && Topics[name] != topic)
            throw new ArgumentException($"Conflicting topology for Kafka topic '{name}'.");
        return this;
    }
    /// <summary>Связывает маршрут одного типа сообщения с явно описанным topic.</summary>
    public KafkaBuilder Publish<T>(string route, string topic) where T : class
    {
        _messaging.EnsureRegistrationPhase(false);
        _routeTopics.Add(topic);
        _messaging.AddRoute<T>(route, _name, topic);
        return this;
    }

    void IConventionPublisherConfiguration.PublishByConvention<TMessage>() => Publish<TMessage>();

    /// <summary>Регистрирует публикацию в topic, названный по типу сообщения.</summary>
    public KafkaBuilder Publish<T>(int partitions = 1, short replicationFactor = 1) where T : class
    {
        _messaging.EnsureRegistrationPhase(false);
        var name = ConventionTopic(typeof(T));
        Topic(name, partitions, replicationFactor);
        return Publish<T>($"{_name}/{ConsumerDiscovery.ContractName(typeof(T))}", name);
    }

    /// <summary>Регистрирует консумеры с общим идентификатором сервиса.</summary>
    [RequiresUnreferencedCode("Consumer scanning requires untrimmed types.")]
    [RequiresDynamicCode("Consumer scanning closes generic methods at runtime.")]
    public KafkaBuilder AddConsumersByConvention(Assembly assembly, int partitions = 1, short replicationFactor = 1, Func<Type, bool>? consumerFilter = null)
    {
        _messaging.EnsureRegistrationPhase(true);
        return AddConsumersByConvention(assembly, _serviceId ?? _messaging.GetRequiredServiceId(), partitions, replicationFactor, consumerFilter);
    }

    /// <summary>Регистрирует обработчики по соглашению, формируя consumer group из ID сервиса и типа обработчика.</summary>
    [RequiresUnreferencedCode("Consumer scanning requires untrimmed types.")]
    [RequiresDynamicCode("Consumer scanning closes generic methods at runtime.")]
    public KafkaBuilder AddConsumersByConvention(Assembly assembly, string serviceId, int partitions = 1, short replicationFactor = 1, Func<Type, bool>? consumerFilter = null)
    {
        _messaging.EnsureRegistrationPhase(true);
        ArgumentNullException.ThrowIfNull(assembly);
        ConsumerDiscovery.ValidateServiceId(serviceId);
        _conventionConfigured = true;
        foreach (var registration in ConsumerDiscovery.FindConsumers(assembly))
        {
            if (consumerFilter is not null && !consumerFilter(registration.Consumer)) continue;
            var pair = (registration.Consumer, registration.Message);
            if (_registeredConsumers.Contains(pair))
                throw new InvalidOperationException($"Consumer '{pair.Consumer.FullName}' for '{pair.Message.FullName}' is already registered.");
            var topic = ConventionTopic(registration.Message);
            Topic(topic, partitions, replicationFactor);
            var group = $"{serviceId}.{registration.Consumer.FullName}";
            ConsumerDiscovery.Register(this, registration, $"{_name}/{group}/{topic}", topic, group, null);
            _conventionConsumers.Add(pair);
        }
        return this;
    }

    private static string ConventionTopic(Type type)
    {
        var source = ConsumerDiscovery.ContractName(type);
        var name = string.Concat(source.Select(c => c switch { '_' => "__", '+' => "_p", '`' => "_g", _ => c.ToString() }));
        if (name.Length > 249 || name is "." or ".." || name.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or '-')))
            throw new InvalidOperationException($"Message type '{type}' cannot be used as a Kafka topic by convention. Configure an explicit topic.");
        return name;
    }
    /// <summary>Регистрирует обработку topic в consumer group с настройками повторов этого подключения.</summary>
    /// <remarks>Экземпляры сервиса используют одну группу для распределения партиций; отдельная группа получает независимый поток.</remarks>
    public KafkaBuilder Consume<T, TConsumer>(string endpoint, string topic, string? group = null,
        Action<RetryOptions>? configureRetry = null) where T : class where TConsumer : class, IConsumer<T>
    {
        _messaging.EnsureRegistrationPhase(true);
        group ??= Options.ConsumerDefaults.Group;
        ArgumentException.ThrowIfNullOrWhiteSpace(group);
        if (_scannedConsumers.Contains((typeof(TConsumer), typeof(T))) || _conventionConsumers.Contains((typeof(TConsumer), typeof(T))))
            throw new InvalidOperationException($"Consumer '{typeof(TConsumer).FullName}' for message '{typeof(T).FullName}' is already registered by scanning on '{_name}'.");
        _messaging.AddConsumer<T, TConsumer>(endpoint);
        var retry = ConsumerDiscovery.CloneRetry(Options.ConsumerDefaults.Retry ??
            throw new ArgumentException("Kafka consumer default retry policy cannot be null."));
        configureRetry?.Invoke(retry);
        retry.Validate();
        Endpoints.Add(new(endpoint, topic, group,
            (message, dispatcher, ct) => dispatcher.DispatchAsync<T, TConsumer>(message, _name, endpoint, retry, _messaging.Json, ct)));
        _registeredConsumers.Add((typeof(TConsumer), typeof(T)));
        return this;
    }

    /// <summary>Находит в переданной сборке классы конфигурации консумеров Kafka и регистрирует их подписки.</summary>
    /// <remarks>Консумеры без конфигурации пропускаются; топология берётся из итоговых настроек.</remarks>
    [RequiresUnreferencedCode("Consumer scanning requires untrimmed consumer and configuration types. Use explicit Consume registration when trimming.")]
    [RequiresDynamicCode("Consumer scanning closes generic registration methods at runtime. Use explicit Consume registration for NativeAOT.")]
    public KafkaBuilder AddConsumersFromAssembly(Assembly assembly)
    {
        _messaging.EnsureRegistrationPhase(true);
        ArgumentNullException.ThrowIfNull(assembly);
        var registrations = ConsumerDiscovery.Find(assembly, typeof(KafkaConsumerConfiguration<,>));
        foreach (var registration in registrations)
        {
            var pair = (registration.Consumer, registration.Message);
            if (_registeredConsumers.Contains(pair))
                throw new InvalidOperationException($"Consumer '{pair.Consumer.FullName}' for message '{pair.Message.FullName}' is already registered on '{_name}'.");
            var options = new KafkaConsumerOptions
            {
                Endpoint = ConsumerDiscovery.EndpointName(_name, registration),
                Group = Options.ConsumerDefaults.Group,
                Retry = ConsumerDiscovery.CloneRetry(Options.ConsumerDefaults.Retry ??
                    throw new ArgumentException("Kafka consumer default retry policy cannot be null."))
            };
            ConsumerDiscovery.ApplyConfiguration(registration.Configuration, options);
            if (string.IsNullOrWhiteSpace(options.Endpoint) || string.IsNullOrWhiteSpace(options.Topic) || string.IsNullOrWhiteSpace(options.Group))
                throw new InvalidOperationException($"Incomplete Kafka configuration for consumer '{pair.Consumer.FullName}', message '{pair.Message.FullName}'.");
            if (options.Retry is null)
                throw new InvalidOperationException($"Retry policy for consumer '{pair.Consumer.FullName}' cannot be null. Use RetryOptions.NoRetry().");
            options.Retry.Validate();
            ConsumerDiscovery.Register(this, registration, options.Endpoint, options.Topic, options.Group,
                (Action<RetryOptions>)(r => ConsumerDiscovery.CopyRetry(options.Retry, r)));
            _consumerTopology.Add(options);
            _scannedConsumers.Add(pair);
        }
        return this;
    }
    internal void Validate()
    {
        (Options.ConsumerDefaults.Retry ?? throw new ArgumentException("Kafka consumer default retry policy cannot be null.")).Validate();
        // Частичные объявления объединяются после завершения настройки подключения.
        foreach (var group in _consumerTopology.GroupBy(o => o.Topic!))
        {
            Topics.TryGetValue(group.Key, out var existing);
            if (group.Any(o => o.Partitions < 0 || o.ReplicationFactor < 0))
                throw new ArgumentException($"Invalid topology for Kafka topic '{group.Key}'.");
            var partitions = group.Select(o => o.Partitions).Append(existing?.Partitions ?? 0).Where(v => v != 0).Distinct().ToArray();
            var replicas = group.Select(o => o.ReplicationFactor).Append(existing?.ReplicationFactor ?? (short)0).Where(v => v != 0).Distinct().ToArray();
            if (partitions.Length != 1 || replicas.Length != 1)
                throw new ArgumentException($"Incomplete or conflicting topology for Kafka topic '{group.Key}': specify partitions and replication factor.");
            Topic(group.Key, partitions[0], replicas[0]);
        }

        ClientProperties = (Options.Connection ?? throw new ArgumentException("Kafka connection settings are required."))
            .CreateClientConfig().ToDictionary(x => x.Key, x => x.Value);
        if (_routeTopics.Concat(Endpoints.Select(e => e.Topic)).Any(t => !Topics.ContainsKey(t)))
            throw new ArgumentException("Declare every topic with Topic(...).");
        if (Endpoints.GroupBy(e => (e.Topic, e.Group)).Any(g => g.Count() > 1))
            throw new ArgumentException("A topic/group pair must have one endpoint within a connection.");
    }
}

public static class KafkaRegistrationExtensions
{
    /// <summary>Добавляет подключение, идентифицируемое типом маркера.</summary>
    public static MessagingBuilder AddKafka<TConnection>(this MessagingBuilder messaging, Action<KafkaBuilder> configure)
        where TConnection : IMessagingConnection
    {
        var name = typeof(TConnection).AssemblyQualifiedName!;
        var builder = new KafkaBuilder(messaging, name);
        configure(builder);
        messaging.AddTypedConnection<TConnection>(builder);
        messaging.AddConnection(name, sp =>
        {
            return new KafkaTransport(name, builder, sp.GetRequiredService<ConsumerDispatcher>(), sp.GetRequiredService<ILogger<KafkaTransport>>());
        });
        return messaging;
    }
}
