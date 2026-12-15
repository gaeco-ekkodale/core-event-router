// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Gaeco.EventRouter.Api.Kafka;
using Gaeco.EventRouter.Api.Options;
using Gaeco.EventRouter.Api.Routing;
using Gaeco.UseCase.Projection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MicrosoftOptions = Microsoft.Extensions.Options.Options;

namespace Gaeco.EventRouter.Api.Tests;

/// <summary>
/// A module may change a use case when its client may read the use case's state topic; the router asks the broker
/// only when the ACLs it keeps do not allow it.
/// </summary>
public sealed class UseCaseAssignmentTests
{
    private static readonly Guid UseCase = Guid.Parse("6c0c63c4-3b5d-4b0a-9a39-2d6f7f2e1a01");
    private static readonly string Topic = $"ekkodale.gaeco.graph.public.{UseCase}.current";

    private readonly FakeAcls _acls = new();
    private readonly Clock _clock = new();
    private readonly WarningLog _log = new();
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;

    private UseCaseAssignment Assignment(UseCaseAssignmentMode mode = UseCaseAssignmentMode.Reject)
    {
        var services = new ServiceCollection().AddScoped<IUseCaseCatalog, Catalog>().BuildServiceProvider();
        return new UseCaseAssignment(_acls, services.GetRequiredService<IServiceScopeFactory>(),
            MicrosoftOptions.Create(new RouterOptions { UseCaseAssignment = mode }), _clock, _log);
    }

    private static AclBinding Acl(string principal, string name, ResourcePatternType pattern = ResourcePatternType.Prefixed,
        AclOperation operation = AclOperation.Read, AclPermissionType permission = AclPermissionType.Allow) => new()
    {
        Pattern = new ResourcePattern { Type = ResourceType.Topic, Name = name, ResourcePatternType = pattern },
        Entry = new AccessControlEntry { Principal = principal, Host = "*", Operation = operation, PermissionType = permission },
    };

    [Fact]
    public async Task AModuleWhoseClientMayReadTheStateTopic_IsAssigned()
    {
        _acls.Bindings = [Acl("User:app-iotmqtt", $"ekkodale.gaeco.graph.public.{UseCase}.")];

        Assert.Null(await Assignment().RefusalAsync("app-iotmqtt", UseCase, _ct));
        Assert.Equal([Topic], _acls.Asked);
    }

    [Fact]
    public async Task AllUseCases_OrReadForEveryone_Count()
    {
        _acls.Bindings = [Acl("User:core-instance", "ekkodale.gaeco.graph.public."), Acl("User:*", Topic, ResourcePatternType.Literal)];
        var assignment = Assignment();

        Assert.Null(await assignment.RefusalAsync("core-instance", UseCase, _ct));
        Assert.Null(await assignment.RefusalAsync("app-iotmqtt", UseCase, _ct));
    }

    [Fact]
    public async Task AModuleWithoutTheRight_IsRefused_WithTheNameOfTheUseCase()
    {
        _acls.Bindings =
        [
            Acl("User:core-instance", "ekkodale.gaeco.graph.public."),
            Acl("User:app-iotmqtt", Topic, ResourcePatternType.Literal, AclOperation.Write),
            Acl("User:app-bactwin", Topic, ResourcePatternType.Literal, AclOperation.Read, AclPermissionType.Deny),
            Acl("User:app-bactwin", "ekkodale.gaeco.graph.public."),
        ];
        var assignment = Assignment();

        Assert.Equal($"App app-iotmqtt is not assigned to use case {UseCase} (Sensors).", await assignment.RefusalAsync("app-iotmqtt", UseCase, _ct));
        Assert.NotNull(await assignment.RefusalAsync("app-bactwin", UseCase, _ct));
    }

    /// <summary>The ACLs are kept for a while; a refusal asks the broker again, so a fresh assignment counts at once.</summary>
    [Fact]
    public async Task TheBroker_IsAskedAgain_BeforeARefusal_AndAfterTheCacheTime()
    {
        var assignment = Assignment();
        Assert.NotNull(await assignment.RefusalAsync("app-iotmqtt", UseCase, _ct));

        _acls.Bindings = [Acl("User:app-iotmqtt", $"ekkodale.gaeco.graph.public.{UseCase}.")];
        Assert.Null(await assignment.RefusalAsync("app-iotmqtt", UseCase, _ct));
        Assert.Null(await assignment.RefusalAsync("app-iotmqtt", UseCase, _ct));
        Assert.Equal(2, _acls.Asked.Count);

        _acls.Bindings = [];
        _clock.Now += UseCaseAssignment.CacheTime;
        Assert.NotNull(await assignment.RefusalAsync("app-iotmqtt", UseCase, _ct));
        Assert.Equal(3, _acls.Asked.Count);
    }

    [Fact]
    public async Task WarnMode_Accepts_AndLogsTheRefusalOnce()
    {
        var assignment = Assignment(UseCaseAssignmentMode.Warn);

        Assert.Null(await assignment.RefusalAsync("app-iotmqtt", UseCase, _ct));
        Assert.Null(await assignment.RefusalAsync("app-iotmqtt", UseCase, _ct));

        var warning = Assert.Single(_log.Warnings);
        Assert.Contains($"App app-iotmqtt is not assigned to use case {UseCase}", warning);
    }

    /// <summary>A broker without authorization checks no rights; neither does the router, which says so once.</summary>
    [Fact]
    public async Task ABrokerWithoutAuthorization_AllowsEverything_AndIsAskedOnce()
    {
        _acls.Failure = new KafkaException(new Error(ErrorCode.SecurityDisabled, "Security features are disabled"));
        var assignment = Assignment();

        Assert.Null(await assignment.RefusalAsync("app-iotmqtt", UseCase, _ct));
        Assert.Null(await assignment.RefusalAsync("app-bactwin", UseCase, _ct));

        Assert.Single(_acls.Asked);
        Assert.Single(_log.Warnings);
    }

    /// <summary>Any other failure fails the step, which is done again; nothing is refused for it.</summary>
    [Fact]
    public async Task ABrokerThatDoesNotAnswer_FailsTheStep_UnlessWarnMode()
    {
        _acls.Failure = new KafkaException(new Error(ErrorCode.Local_TimedOut, "timed out"));

        await Assert.ThrowsAsync<KafkaException>(() => Assignment().RefusalAsync("app-iotmqtt", UseCase, _ct));
        Assert.Null(await Assignment(UseCaseAssignmentMode.Warn).RefusalAsync("app-iotmqtt", UseCase, _ct));
    }

    private sealed class FakeAcls : IAclView
    {
        public List<AclBinding> Bindings { get; set; } = [];

        public KafkaException? Failure { get; set; }

        public List<string> Asked { get; } = [];

        public Task<IReadOnlyList<AclBinding>> DescribeTopicAclsAsync(string topic, CancellationToken cancellationToken)
        {
            Asked.Add(topic);
            return Failure is { } failure ? Task.FromException<IReadOnlyList<AclBinding>>(failure) : Task.FromResult<IReadOnlyList<AclBinding>>(Bindings.ToList());
        }
    }

    private sealed class Catalog : IUseCaseCatalog
    {
        public Task<IReadOnlyList<UseCaseInfo>> GetUseCasesAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<UseCaseInfo>>([new UseCaseInfo(UseCase, "Sensors", null)]);

        public Task<IReadOnlyList<UseCaseInfo>> GetUseCasesAsync(IEnumerable<Guid> useCaseIds, CancellationToken cancellationToken = default) =>
            GetUseCasesAsync(cancellationToken);

        public Task<UseCaseInfo?> FindUseCaseAsync(Guid useCaseId, CancellationToken cancellationToken = default) =>
            Task.FromResult(useCaseId == UseCase ? new UseCaseInfo(UseCase, "Sensors", null) : null);
    }

    private sealed class Clock : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = DateTimeOffset.UtcNow;

        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class WarningLog : ILogger<UseCaseAssignment>
    {
        public List<string> Warnings { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning)
                Warnings.Add(formatter(state, exception));
        }
    }
}
