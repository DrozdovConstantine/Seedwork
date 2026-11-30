using Microsoft.Extensions.DependencyInjection;
using SeedWork.Application;

namespace SeedWork.Application.Tests;

public sealed class PipelineContinuationTests
{
    [Theory]
    [InlineData(7)]
    [InlineData(8)]
    [InlineData(9)]
    [InlineData(10)]
    public async Task RetainedNextAtDepth_UsesItsOwnContextDuringOverlappingRequests(int position)
    {
        using var provider = new ServiceCollection().BuildServiceProvider();
        using var scope = provider.CreateScope();
        using var firstCancellation = new CancellationTokenSource();
        using var secondCancellation = new CancellationTokenSource();
        var firstRequest = new ContinuationRequest("first");
        var secondRequest = new ContinuationRequest("second");
        var firstResponse = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var continuations = new Dictionary<ContinuationRequest, UseCaseNext<string>>();
        var downstreamCalls = new List<(ContinuationRequest Request, CancellationToken Token)>();
        var steps = CreatePrefix(position);
        steps.Add(_ => new ContinuationTestStep((request, _, next) =>
        {
            continuations.Add(request, next);
            return Task.FromResult("deferred");
        }));
        var downstreamResolutions = 0;
        steps.Add(scopedServices =>
        {
            Assert.Same(scope.ServiceProvider, scopedServices);
            downstreamResolutions++;
            return new ContinuationTestStep((_, _, next) => next());
        });

        Assert.Equal("deferred", await PipelineInvoker.InvokeResolvedAsync(firstRequest, firstCancellation.Token, steps, scope.ServiceProvider, HandleAsync));
        Assert.Equal("deferred", await PipelineInvoker.InvokeResolvedAsync(secondRequest, secondCancellation.Token, steps, scope.ServiceProvider, HandleAsync));
        Assert.Empty(downstreamCalls);
        Assert.Equal(0, downstreamResolutions);

        var first = continuations[firstRequest]();
        try
        {
            Assert.False(first.IsCompleted);
            Assert.Equal("second", await continuations[secondRequest]());
            var error = await Assert.ThrowsAsync<InvalidOperationException>(async () => await continuations[firstRequest]());
            Assert.Equal("Pipeline next can only be called once.", error.Message);

            Assert.Equal(
            [
                (firstRequest, firstCancellation.Token),
                (secondRequest, secondCancellation.Token)
            ], downstreamCalls);
            Assert.Equal(2, downstreamResolutions);
        }
        finally
        {
            firstResponse.TrySetResult("first");
        }
        Assert.Equal("first", await first);

        Task<string> HandleAsync(ContinuationRequest request, CancellationToken token)
        {
            downstreamCalls.Add((request, token));
            return request == firstRequest ? firstResponse.Task : Task.FromResult(request.Value);
        }
    }

    [Theory]
    [InlineData(7)]
    [InlineData(8)]
    public async Task CanceledNextAtDepth_RejectsRetryOnSameContinuation(int position)
    {
        using var provider = new ServiceCollection().BuildServiceProvider();
        using var scope = provider.CreateScope();
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        UseCaseNext<string>? retained = null;
        var steps = CreatePrefix(position);
        steps.Add(_ => new ContinuationTestStep((_, _, next) =>
        {
            retained = next;
            return Task.FromResult("deferred");
        }));
        var handlerCalls = 0;
        var request = new ContinuationRequest("recovered");

        Assert.Equal("deferred", await PipelineInvoker.InvokeResolvedAsync(request, cancellation.Token, steps, scope.ServiceProvider, HandleAsync));
        var next = Assert.IsType<UseCaseNext<string>>(retained);
        var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => next());
        Assert.Equal(cancellation.Token, canceled.CancellationToken);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await next());

        Assert.Equal("deferred", await PipelineInvoker.InvokeResolvedAsync(request, CancellationToken.None, steps, scope.ServiceProvider, HandleAsync));
        Assert.Equal("recovered", await Assert.IsType<UseCaseNext<string>>(retained)());
        Assert.Equal(2, handlerCalls);

        Task<string> HandleAsync(ContinuationRequest input, CancellationToken token)
        {
            handlerCalls++;
            return token.IsCancellationRequested ? Task.FromCanceled<string>(token) : Task.FromResult(input.Value);
        }
    }

    private static List<Func<IServiceProvider, IUseCaseStep<ContinuationRequest, string>>> CreatePrefix(int length)
        => Enumerable.Repeat<Func<IServiceProvider, IUseCaseStep<ContinuationRequest, string>>>(
            _ => new ContinuationTestStep((_, _, next) => next()), length).ToList();
}

internal sealed record ContinuationRequest(string Value);

internal sealed class ContinuationTestStep(Func<ContinuationRequest, CancellationToken, UseCaseNext<string>, Task<string>> invoke)
    : IUseCaseStep<ContinuationRequest, string>
{
    public Task<string> InvokeAsync(ContinuationRequest request, CancellationToken cancellationToken, UseCaseNext<string> next)
        => invoke(request, cancellationToken, next);
}
