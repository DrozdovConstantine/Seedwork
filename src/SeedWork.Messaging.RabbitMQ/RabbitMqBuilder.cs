using System.Reflection;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;

namespace SeedWork.Messaging.RabbitMQ;

/// <summary>Настройки одного подключения RabbitMQ.</summary>
public sealed class RabbitMqOptions
{
    /// <summary>Один из двух способов задания AMQP-соединения: URI или отдельные поля.</summary>
    public IRabbitMqConnectionSettings? Connection { get; set; }
    /// <summary>Имя подключения, отображаемое брокером.</summary>
    public string? ClientProvidedName { get; set; }
    /// <summary>Проверка существующей топологии либо создание недостающих ресурсов при запуске.</summary>
    public TopologyMode Topology { get; set; } = TopologyMode.ValidateOnly;
    /// <summary>Базовый URI Management API с завершающим слешем; необходим для проверки топологии без изменений.</summary>
    public Uri? ManagementUri { get; set; }
    /// <summary>Задержка перед восстановлением соединения и всех его консумеров.</summary>
    public TimeSpan ReconnectInterval { get; set; } = TimeSpan.FromSeconds(5);
    /// <summary>Значения по умолчанию для потребителей этого подключения.</summary>
    public RabbitMqConsumerDefaults ConsumerDefaults { get; } = new();
    /// <summary>Параметры объявляемых очередей; по умолчанию используются устойчивые quorum queues.</summary>
    public RabbitMqQueueTopology QueueTopology { get; } = new();
}

/// <summary>Настройки очередей подключения RabbitMQ.</summary>
public sealed class RabbitMqQueueTopology
{
    public bool Durable { get; set; } = true;
    public bool Exclusive { get; set; }
    public bool AutoDelete { get; set; }
    public string QueueType { get; set; } = "quorum";
    public bool SingleActiveConsumer { get; set; } = true;
    public int? DeliveryLimit { get; set; } = -1;
    internal RabbitMqQueueTopology Copy() => (RabbitMqQueueTopology)MemberwiseClone();
}

/// <summary>Общие настройки потребителей одного подключения RabbitMQ.</summary>
public sealed class RabbitMqConsumerDefaults
{
    /// <summary>Тип exchange по умолчанию; может быть переопределён подпиской.</summary>
    public RabbitMqExchangeType ExchangeType { get; set; } = RabbitMqExchangeType.Topic;
    /// <summary>Политика повторов по умолчанию; каждый потребитель получает её копию.</summary>
    public RetryOptions Retry { get; set; } = RetryOptions.NoRetry();
}

internal sealed record RabbitRoute(string Exchange, string RoutingKey);
internal sealed record RabbitEndpoint(string Name, string Queue, string Exchange, string BindingKey, string ErrorQueue,
    Func<TransportMessage, ConsumerDispatcher, CancellationToken, Task<ConsumerFailure?>> Dispatch);

/// <summary>Описывает exchanges, маршруты публикации и очереди обработки одного подключения RabbitMQ.</summary>
public sealed class RabbitMqBuilder : IConventionPublisherConfiguration, IConventionConsumerConfiguration
{
    internal RabbitMqOptions Options { get; } = new();
    internal ConnectionFactory? ConnectionFactory { get; private set; }
    internal Dictionary<string, string> Exchanges { get; } = new(StringComparer.Ordinal);
    internal Dictionary<string, RabbitRoute> Routes { get; } = new(StringComparer.Ordinal);
    internal List<RabbitEndpoint> Endpoints { get; } = [];
    internal Dictionary<string, (RabbitMqQueueTopology Consumer, RabbitMqQueueTopology Error)> QueueOverrides { get; } = new(StringComparer.Ordinal);
    internal Dictionary<string, (bool Durable, bool AutoDelete)> ExchangeOverrides { get; } = new(StringComparer.Ordinal);
    private readonly List<RabbitMqConsumerOptions> _consumerTopology = [];
    private string? _serviceId;
    private bool _conventionConfigured;
    private readonly MessagingBuilder _messaging;
    private readonly string _name;
    private readonly HashSet<(Type Consumer, Type Message)> _registeredConsumers = [];
    private readonly HashSet<(Type Consumer, Type Message)> _scannedConsumers = [];
    private readonly HashSet<(Type Consumer, Type Message)> _conventionConsumers = [];
    internal RabbitMqBuilder(MessagingBuilder messaging, string name) => (_messaging, _name) = (messaging, name);

    /// <summary>Задаёт идентификатор сервиса для подписок этого подключения.</summary>
    public RabbitMqBuilder UseServiceId(string serviceId)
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
    /// <summary>Задаёт параметры соединения, проверки топологии и восстановления.</summary>
    public RabbitMqBuilder Configure(Action<RabbitMqOptions> configure) { configure(Options); return this; }
    /// <summary>Описывает durable exchange с типом подключения по умолчанию.</summary>
    public RabbitMqBuilder Exchange(string name) => Exchange(name, Options.ConsumerDefaults.ExchangeType);
    /// <summary>Описывает durable exchange указанного типа; существующий должен иметь совместимые параметры.</summary>
    public RabbitMqBuilder Exchange(string name, RabbitMqExchangeType type)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var brokerType = type switch
        {
            RabbitMqExchangeType.Topic => ExchangeType.Topic,
            RabbitMqExchangeType.Direct => ExchangeType.Direct,
            RabbitMqExchangeType.Fanout => ExchangeType.Fanout,
            _ => throw new ArgumentOutOfRangeException(nameof(type), type, "Unknown RabbitMQ exchange type.")
        };
        if (!Exchanges.TryAdd(name, brokerType) && Exchanges[name] != brokerType) throw new ArgumentException($"Conflicting types for RabbitMQ exchange '{name}'.");
        return this;
    }

    /// <summary>Задаёт тип и параметры отдельного exchange.</summary>
    public RabbitMqBuilder Exchange(string name, RabbitMqExchangeType type, bool durable, bool autoDelete)
    {
        Exchange(name, type);
        if (!ExchangeOverrides.TryAdd(name, (durable, autoDelete)) && ExchangeOverrides[name] != (durable, autoDelete))
            throw new ArgumentException($"Conflicting options for exchange '{name}'.");
        return this;
    }

    /// <summary>Переопределяет настройки входной очереди и очереди ошибок подписки.</summary>
    public RabbitMqBuilder ConfigureQueues(string endpoint, Action<RabbitMqQueueTopology> consumer, Action<RabbitMqQueueTopology> error)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
        ArgumentNullException.ThrowIfNull(consumer);
        ArgumentNullException.ThrowIfNull(error);
        var input = Options.QueueTopology.Copy();
        var failure = Options.QueueTopology.Copy();
        failure.SingleActiveConsumer = false;
        failure.DeliveryLimit = null;
        consumer(input);
        error(failure);
        if (!QueueOverrides.TryAdd(endpoint, (input, failure))) throw new ArgumentException($"Duplicate queue options for '{endpoint}'.");
        return this;
    }

    internal (RabbitMqQueueTopology Consumer, RabbitMqQueueTopology Error) GetQueueOptions(string endpoint)
    {
        if (QueueOverrides.TryGetValue(endpoint, out var result)) return result;
        var error = Options.QueueTopology.Copy();
        error.SingleActiveConsumer = false;
        error.DeliveryLimit = null;
        return (Options.QueueTopology, error);
    }

    /// <summary>Связывает маршрут с exchange и routing key; ключ отдельной публикации может переопределить routing key.</summary>
    public RabbitMqBuilder Publish<T>(string route, string exchange, string routingKey = "") where T : class
    {
        _messaging.EnsureRegistrationPhase(false);
        _messaging.AddRoute<T>(route, _name, route);
        Routes.Add(route, new(exchange, routingKey));
        return this;
    }

    void IConventionPublisherConfiguration.PublishByConvention<TMessage>() => Publish<TMessage>();

    /// <summary>Публикация по соглашению: exchange и маршрут определяются именем контракта.</summary>
    public RabbitMqBuilder Publish<T>() where T : class
    {
        _messaging.EnsureRegistrationPhase(false);
        var name = ConsumerDiscovery.ContractName(typeof(T));
        ValidateConventionName(name);
        Exchange(name);
        return Publish<T>($"{_name}/{name}", name, name);
    }

    /// <summary>Регистрирует консумеры с общим идентификатором сервиса.</summary>
    [RequiresUnreferencedCode("Consumer scanning requires untrimmed types.")]
    [RequiresDynamicCode("Consumer scanning closes generic methods at runtime.")]
    public RabbitMqBuilder AddConsumersByConvention(Assembly assembly, Func<Type, bool>? consumerFilter = null)
    {
        _messaging.EnsureRegistrationPhase(true);
        return AddConsumersByConvention(assembly, _serviceId ?? _messaging.GetRequiredServiceId(), consumerFilter);
    }

    /// <summary>Регистрирует обработчики по соглашению, формируя очередь по ID сервиса и типу обработчика.</summary>
    [RequiresUnreferencedCode("Consumer scanning requires untrimmed types.")]
    [RequiresDynamicCode("Consumer scanning closes generic methods at runtime.")]
    public RabbitMqBuilder AddConsumersByConvention(Assembly assembly, string serviceId, Func<Type, bool>? consumerFilter = null)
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
            var exchange = ConsumerDiscovery.ContractName(registration.Message);
            var consumerName = registration.Consumer.FullName!;
            var queue = $"{serviceId}.{consumerName.Length}.{consumerName}.{exchange}";
            ValidateConventionName(exchange);
            ValidateConventionName(queue + "_error");
            Exchange(exchange);
            ConsumerDiscovery.Register(this, registration, $"{_name}/{queue}", queue, exchange, exchange, null, null);
            _conventionConsumers.Add(pair);
        }
        return this;
    }

    private static void ValidateConventionName(string name)
    {
        if (name.StartsWith("amq.", StringComparison.OrdinalIgnoreCase) || System.Text.Encoding.UTF8.GetByteCount(name) > 255)
            throw new InvalidOperationException($"RabbitMQ topology name '{name}' is reserved or exceeds 255 UTF-8 bytes; configure the subscription explicitly.");
    }

    /// <summary>Описывает последовательную обработку очереди, binding, повторы и отдельную очередь ошибок.</summary>
    /// <remarks>
    /// Binding key по умолчанию равен #, что соответствует всем ключам только для topic exchange.
    /// По умолчанию error queue называется как входная очередь с суффиксом _error.
    /// </remarks>
    public RabbitMqBuilder Consume<T, TConsumer>(string endpoint, string queue, string exchange,
        string bindingKey = "#", Action<RetryOptions>? configureRetry = null, string? errorQueue = null)
        where T : class where TConsumer : class, IConsumer<T>
    {
        _messaging.EnsureRegistrationPhase(true);
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        if (_scannedConsumers.Contains((typeof(TConsumer), typeof(T))) || _conventionConsumers.Contains((typeof(TConsumer), typeof(T))))
            throw new InvalidOperationException($"Consumer '{typeof(TConsumer).FullName}' for message '{typeof(T).FullName}' is already registered by scanning on '{_name}'.");
        _messaging.AddConsumer<T, TConsumer>(endpoint);
        var retry = ConsumerDiscovery.CloneRetry(Options.ConsumerDefaults.Retry ??
            throw new ArgumentException("RabbitMQ consumer default retry policy cannot be null."));
        configureRetry?.Invoke(retry);
        retry.Validate();
        Endpoints.Add(new(endpoint, queue, exchange, bindingKey, errorQueue ?? queue + "_error",
            (message, dispatcher, ct) => dispatcher.DispatchAsync<T, TConsumer>(message, _name, endpoint, retry, _messaging.Json, ct)));
        _registeredConsumers.Add((typeof(TConsumer), typeof(T)));
        return this;
    }

    /// <summary>Находит в переданной сборке классы конфигурации консумеров RabbitMQ и регистрирует их подписки.</summary>
    /// <remarks>Консумеры без конфигурации пропускаются; топология берётся из итоговых настроек.</remarks>
    [RequiresUnreferencedCode("Consumer scanning requires untrimmed consumer and configuration types. Use explicit Consume registration when trimming.")]
    [RequiresDynamicCode("Consumer scanning closes generic registration methods at runtime. Use explicit Consume registration for NativeAOT.")]
    public RabbitMqBuilder AddConsumersFromAssembly(Assembly assembly)
    {
        _messaging.EnsureRegistrationPhase(true);
        ArgumentNullException.ThrowIfNull(assembly);
        var registrations = ConsumerDiscovery.Find(assembly, typeof(RabbitMqConsumerConfiguration<,>));
        foreach (var registration in registrations)
        {
            var pair = (registration.Consumer, registration.Message);
            if (_registeredConsumers.Contains(pair))
                throw new InvalidOperationException($"Consumer '{pair.Consumer.FullName}' for message '{pair.Message.FullName}' is already registered on '{_name}'.");
            var options = new RabbitMqConsumerOptions
            {
                Endpoint = ConsumerDiscovery.EndpointName(_name, registration),
                ExchangeType = Options.ConsumerDefaults.ExchangeType,
                Retry = ConsumerDiscovery.CloneRetry(Options.ConsumerDefaults.Retry ??
                    throw new ArgumentException("RabbitMQ consumer default retry policy cannot be null."))
            };
            ConsumerDiscovery.ApplyConfiguration(registration.Configuration, options);
            if (string.IsNullOrWhiteSpace(options.Endpoint) || string.IsNullOrWhiteSpace(options.Queue) ||
                string.IsNullOrWhiteSpace(options.Exchange) || options.BindingKey is null ||
                options.ErrorQueue is not null && string.IsNullOrWhiteSpace(options.ErrorQueue))
                throw new InvalidOperationException($"Incomplete RabbitMQ configuration for consumer '{pair.Consumer.FullName}', message '{pair.Message.FullName}'.");
            if (options.Retry is null)
                throw new InvalidOperationException($"Retry policy for consumer '{pair.Consumer.FullName}' cannot be null. Use RetryOptions.NoRetry().");
            options.Retry.Validate();
            ConsumerDiscovery.Register(this, registration, options.Endpoint, options.Queue, options.Exchange,
                options.BindingKey, (Action<RetryOptions>)(r => ConsumerDiscovery.CopyRetry(options.Retry, r)), options.ErrorQueue);
            _consumerTopology.Add(options);
            _scannedConsumers.Add(pair);
        }
        return this;
    }

    internal void Validate()
    {
        (Options.ConsumerDefaults.Retry ?? throw new ArgumentException("RabbitMQ consumer default retry policy cannot be null.")).Validate();
        ConnectionFactory = (Options.Connection ?? throw new ArgumentException("RabbitMQ connection settings are required."))
            .CreateFactory();
        ConnectionFactory.ClientProvidedName = Options.ClientProvidedName;
        ConnectionFactory.AutomaticRecoveryEnabled = false;
        ConnectionFactory.ConsumerDispatchConcurrency = 1;
        // Все подписки задают тип, включая Topic по умолчанию; конфликт не зависит от порядка объявлений.
        foreach (var options in _consumerTopology)
            Exchange(options.Exchange!, options.ExchangeType);

        if (Options.ReconnectInterval <= TimeSpan.Zero) throw new ArgumentException("Reconnect interval must be positive.");
        if (Options.Topology == TopologyMode.ValidateOnly && Options.ManagementUri is null)
            throw new ArgumentException("ValidateOnly requires ManagementUri to inspect queue arguments, exchanges and bindings without changing them.");
        if (Routes.Values.Any(r => !Exchanges.ContainsKey(r.Exchange)) || Endpoints.Any(e => !Exchanges.ContainsKey(e.Exchange)))
            throw new ArgumentException("Declare every exchange with Exchange(...).");
        if (QueueOverrides.Keys.Any(name => !Endpoints.Any(e => e.Name == name)))
            throw new ArgumentException("Queue options reference an unknown endpoint.");
        var queues = Endpoints.SelectMany(e => new[] { e.Queue, e.ErrorQueue }).ToArray();
        if (queues.Any(string.IsNullOrWhiteSpace) || queues.Distinct(StringComparer.Ordinal).Count() != queues.Length)
            throw new ArgumentException("Consumer and error queues must be distinct within a connection.");
    }
}

public static class RabbitMqRegistrationExtensions
{
    /// <summary>Добавляет подключение, идентифицируемое типом маркера.</summary>
    public static MessagingBuilder AddRabbitMq<TConnection>(this MessagingBuilder messaging, Action<RabbitMqBuilder> configure)
        where TConnection : IMessagingConnection
    {
        var name = typeof(TConnection).AssemblyQualifiedName!;
        var builder = new RabbitMqBuilder(messaging, name);
        configure(builder);
        messaging.AddTypedConnection<TConnection>(builder);
        messaging.AddConnection(name, sp =>
        {
            return new RabbitMqTransport(name, builder, sp.GetRequiredService<ConsumerDispatcher>(),
                sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<RabbitMqTransport>>());
        });
        return messaging;
    }
}
