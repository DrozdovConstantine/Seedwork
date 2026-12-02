using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace SeedWork.Messaging;

/// <summary>Регистрирует публикацию по соглашению конкретного транспорта.</summary>
public interface IConventionPublisherConfiguration
{
    /// <summary>Добавляет маршрут сообщения с настройками по умолчанию.</summary>
    void PublishByConvention<TMessage>() where TMessage : class;
}

/// <summary>Регистрирует consumers по соглашению транспорта.</summary>
public interface IConventionConsumerConfiguration
{
    /// <summary>Регистрирует consumers из сборки.</summary>
    [RequiresUnreferencedCode("Consumer scanning requires untrimmed types.")]
    [RequiresDynamicCode("Consumer scanning closes generic methods at runtime.")]
    void AddConsumersByConvention(Assembly assembly, Func<Type, bool>? consumerFilter);
}
/// <summary>Контракт адаптера брокера: подготовка, приём и отправка сериализованных сообщений.</summary>
public interface IMessageTransport : IAsyncDisposable
{
    /// <summary>Указывает, требуется ли подключение зарегистрированным маршрутам или подпискам.</summary>
    bool IsUsed => true;
    /// <summary>Проверяет конфигурацию без сетевых операций.</summary>
    void ValidateConfiguration() { }
    /// <summary>Уникальное имя подключения, на которое ссылаются маршруты.</summary>
    string Name { get; }
    /// <summary>Подготавливает соединение и проверяет либо создаёт топологию до запуска консумеров.</summary>
    Task InitializeAsync(CancellationToken cancellationToken);
    /// <summary>Обслуживает приём сообщений и завершает обработчики при отмене.</summary>
    Task RunAsync(CancellationToken cancellationToken);
    /// <summary>Отправляет готовое сообщение в назначение адаптера с ожиданием подтверждения брокера.</summary>
    Task PublishAsync(string destination, TransportMessage message, CancellationToken cancellationToken);
}

/// <summary>Связывает подключение, назначение адаптера и точный тип публикуемого контракта.</summary>
public sealed record MessageRoute(string Connection, string Destination, Type MessageType);

/// <summary>Собирает конфигурацию шины до запуска host; изменение настроек после регистрации не поддерживается.</summary>
public sealed class MessagingBuilder
{
    /// <summary>Возвращает имя маршрута, создаваемого соглашением для подключения и сообщения.</summary>
    public static string ConventionRoute<TConnection, TMessage>() where TConnection : IMessagingConnection where TMessage : class
        => $"{typeof(TConnection).AssemblyQualifiedName}/{typeof(TMessage).FullName}";
    /// <summary>Коллекция DI для регистрации зависимостей адаптеров и консумеров.</summary>
    public IServiceCollection Services { get; }
    /// <summary>Общие настройки JSON; становятся доступными только для чтения после регистрации шины.</summary>
    public JsonSerializerOptions Json { get; } = new(JsonSerializerDefaults.Web);
    internal Dictionary<string, MessageRoute> Routes { get; } = new(StringComparer.Ordinal);
    private readonly HashSet<string> _connections = new(StringComparer.Ordinal);
    private readonly HashSet<string> _endpoints = new(StringComparer.Ordinal);
    private readonly Dictionary<Type, object> _typedConnections = [];
    internal string? RegistrationPhase { get; set; }
    private string? _serviceId;

    /// <summary>Задаёт стабильный идентификатор сервиса для подписок по соглашению.</summary>
    public void UseServiceId(string serviceId)
    {
        if (RegistrationPhase != "AddMessagingConnections")
            throw new InvalidOperationException("Configure the service ID inside AddMessagingConnections.");
        ConsumerDiscovery.ValidateServiceId(serviceId);
        if (_serviceId is not null)
            throw new InvalidOperationException("Service ID is already configured.");
        _serviceId = serviceId;
    }

    /// <summary>Проверяет фазу настройки подключений.</summary>
    public void EnsureConnectionRegistrationPhase()
    {
        if (RegistrationPhase != "AddMessagingConnections")
            throw new InvalidOperationException("Configure connection service ID inside AddMessagingConnections.");
    }
    /// <summary>Возвращает идентификатор сервиса, необходимый для подписок по соглашению.</summary>
    public string GetRequiredServiceId() => _serviceId
        ?? throw new InvalidOperationException("Configure the service ID using UseServiceId before registering consumers by convention.");
    /// <summary>Проверяет, что маршрут или подписка добавляется в соответствующей фазе регистрации.</summary>
    public void EnsureRegistrationPhase(bool consumers)
    {
        var required = consumers ? "AddMessageConsumers" : "AddMessagePublishing";
        if (RegistrationPhase != required)
            throw new InvalidOperationException($"Register {(consumers ? "consumers" : "publishers")} inside {required}.");
    }

    /// <summary>Сохраняет конфигурацию подключения для независимой настройки маршрутов.</summary>
    public void AddTypedConnection<TConnection>(object configuration) where TConnection : IMessagingConnection
    {
        if (!_typedConnections.TryAdd(typeof(TConnection), configuration))
            throw new ArgumentException($"Duplicate connection marker: {typeof(TConnection)}");
    }

    /// <summary>Возвращает конфигурацию зарегистрированного подключения.</summary>
    public TBuilder Connection<TConnection, TBuilder>() where TConnection : IMessagingConnection where TBuilder : class
        => _typedConnections.TryGetValue(typeof(TConnection), out var value) && value is TBuilder builder
            ? builder : throw new InvalidOperationException($"Connection {typeof(TConnection)} is not registered with builder {typeof(TBuilder)}.");

    /// <summary>Регистрирует публикацию сообщения по соглашению выбранного подключения.</summary>
    public void Publish<TConnection, TMessage>() where TConnection : IMessagingConnection where TMessage : class
    {
        EnsureRegistrationPhase(false);
        if (!_typedConnections.TryGetValue(typeof(TConnection), out var configuration))
            throw new InvalidOperationException($"Connection {typeof(TConnection)} is not registered.");
        if (configuration is not IConventionPublisherConfiguration publisher)
            throw new InvalidOperationException($"Connection {typeof(TConnection)} does not support convention publishing.");
        publisher.PublishByConvention<TMessage>();
    }

    /// <summary>Регистрирует обработчики из сборок по соглашению подключения.</summary>
    [RequiresUnreferencedCode("Consumer scanning requires untrimmed types.")]
    [RequiresDynamicCode("Consumer scanning closes generic methods at runtime.")]
    public void AddConsumersFromAssembliesByConvention<TConnection>(IEnumerable<Assembly> assemblies, Func<Type, bool>? consumerFilter = null)
        where TConnection : IMessagingConnection
    {
        EnsureRegistrationPhase(true);
        ArgumentNullException.ThrowIfNull(assemblies);
        var unique = assemblies.ToArray();
        if (unique.Length == 0 || unique.Any(a => a is null))
            throw new ArgumentException("At least one non-null assembly is required.", nameof(assemblies));
        if (!_typedConnections.TryGetValue(typeof(TConnection), out var configuration))
            throw new InvalidOperationException($"Connection {typeof(TConnection)} is not registered.");
        if (configuration is not IConventionConsumerConfiguration consumers)
            throw new InvalidOperationException($"Connection {typeof(TConnection)} does not support convention consumers.");
        foreach (var assembly in unique.Distinct()) consumers.AddConsumersByConvention(assembly, consumerFilter);
    }
    internal MessagingBuilder(IServiceCollection services) => Services = services;

    /// <summary>Регистрирует один экземпляр адаптера под уникальным именем подключения.</summary>
    public void AddConnection(string name, Func<IServiceProvider, IMessageTransport> factory)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (!_connections.Add(name)) throw new ArgumentException($"Duplicate connection: {name}");
        Services.AddSingleton(factory);
    }

    /// <summary>Добавляет маршрут для одного типа сообщения; назначение интерпретируется выбранным адаптером.</summary>
    public void AddRoute<T>(string name, string connection, string destination) where T : class
    {
        EnsureRegistrationPhase(false);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        if (!Routes.TryAdd(name, new(connection, destination, typeof(T))))
            throw new ArgumentException($"Duplicate route: {name}");
    }

    /// <summary>Регистрирует scoped-консумер и уникальное имя endpoint; подписку на брокер создаёт адаптер.</summary>
    public void AddConsumer<T, TConsumer>(string endpoint) where T : class where TConsumer : class, IConsumer<T>
    {
        EnsureRegistrationPhase(true);
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
        if (!_endpoints.Add(endpoint)) throw new ArgumentException($"Duplicate endpoint: {endpoint}");
        Services.TryAddScoped<TConsumer>();
    }

    internal void Validate()
    {
        foreach (var route in Routes.Values)
            if (!_connections.Contains(route.Connection)) throw new ArgumentException($"Unknown connection: {route.Connection}");
        Json.MakeReadOnly(populateMissingResolver: true);
    }
}

public static class MessagingServiceCollectionExtensions
{
    /// <summary>Регистрирует подключения без включения публикации или потребления.</summary>
    public static IServiceCollection AddMessagingConnections(this IServiceCollection services, Action<MessagingBuilder> configure)
    {
        if (services.Any(x => x.ServiceType == typeof(MessagingBuilder))) throw new InvalidOperationException("Messaging is already registered.");
        var builder = new MessagingBuilder(services);
        services.AddSingleton(builder);
        services.AddLogging();
        services.AddSingleton<ConsumerDispatcher>();
        services.AddHostedService<MessagingHostedService>();
        builder.RegistrationPhase = "AddMessagingConnections";
        try { configure(builder); } finally { builder.RegistrationPhase = null; }
        return services;
    }

    /// <summary>Включает публикацию и добавляет её маршруты.</summary>
    public static IServiceCollection AddMessagePublishing(this IServiceCollection services, Action<MessagingBuilder> configure)
    {
        var builder = GetBuilder(services);
        var previousPhase = builder.RegistrationPhase;
        builder.RegistrationPhase = "AddMessagePublishing";
        try { configure(builder); } finally { builder.RegistrationPhase = previousPhase; }
        services.TryAddSingleton<IMessagePublisher, MessagePublisher>();
        return services;
    }

    /// <summary>Включает потребление и добавляет подписки.</summary>
    public static IServiceCollection AddMessageConsumers(this IServiceCollection services, Action<MessagingBuilder> configure)
    {
        var builder = GetBuilder(services);
        var previousPhase = builder.RegistrationPhase;
        builder.RegistrationPhase = "AddMessageConsumers";
        try { configure(builder); } finally { builder.RegistrationPhase = previousPhase; }
        return services;
    }

    private static MessagingBuilder GetBuilder(IServiceCollection services) =>
        services.FirstOrDefault(x => x.ServiceType == typeof(MessagingBuilder))?.ImplementationInstance as MessagingBuilder
        ?? throw new InvalidOperationException("Call AddMessagingConnections first.");
}

internal sealed class MessagingHostedService(MessagingBuilder builder, IEnumerable<IMessageTransport> transports) : BackgroundService
{
    private readonly IMessageTransport[] _transports = transports.Where(t => t.IsUsed).ToArray();
    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        builder.Validate();
        foreach (var transport in _transports) transport.ValidateConfiguration();
        // Ошибка топологии любого подключения должна обнаружиться до начала обработки сообщений.
        foreach (var transport in _transports) await transport.InitializeAsync(cancellationToken);
        await base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var tasks = _transports.Select(t => t.RunAsync(linked.Token)).ToList();
        try
        {
            while (tasks.Count > 0)
            {
                var completed = await Task.WhenAny(tasks);
                await completed;
                tasks.Remove(completed);
            }
        }
        finally
        {
            // При остановке или сбое одного транспорта отменяем остальные и ждём их завершения.
            await linked.CancelAsync();
            try { await Task.WhenAll(tasks); } catch when (linked.IsCancellationRequested) { }
        }
    }
}
