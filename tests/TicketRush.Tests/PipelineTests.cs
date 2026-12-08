using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Caching;
using TicketRush.Core.Domain;
using TicketRush.Core.Messaging;
using TicketRush.Core.Options;
using TicketRush.Core.Processing;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace TicketRush.Tests;

public class BatchProcessorTests
{
    private readonly ManualTime _time = new();
    private readonly FakeReservations _repo;
    private readonly FakeStatuses _statuses = new();
    private readonly FakeCache _cache = new();
    private readonly ReservationBatchProcessor _sut;
    private ulong _tag;

    public BatchProcessorTests()
    {
        _repo = new FakeReservations(_time);
        _repo.Shows[1] = Make.Show(seats: 10, maxPerFan: 4);
        var showCache = Make.ShowCache(_cache, new FakeShows(), _time);
        _sut = new ReservationBatchProcessor(_repo, _statuses, showCache, MsOptions.Create(Make.Rabbit(maxRetries: 3)), NullLogger<ReservationBatchProcessor>.Instance);
    }

    private IncomingDelivery Deliver(ReservationMessage m, int retry = 0) =>
        new(++_tag, JsonSerializer.SerializeToUtf8Bytes(m, Make.Json), retry, m.RequestId.ToString("N"));

    [Fact]
    public async Task Confirms_and_rejects_writes_statuses_and_pushes_new_seat_count_to_cache()
    {
        var a = Make.Request("a", seats: 4, secondsAfterNoon: 1);
        var b = Make.Request("b", seats: 4, secondsAfterNoon: 2);
        var c = Make.Request("c", seats: 4, secondsAfterNoon: 3);

        var result = await _sut.ProcessAsync([Deliver(a), Deliver(b), Deliver(c)], default);

        Assert.Equal(3, result.Completed.Count);
        Assert.Empty(result.Retry);
        Assert.Empty(result.DeadLetter);
        Assert.Equal(ReservationState.Confirmed, _statuses.Saved[a.RequestId].State);
        Assert.Equal(RejectReason.NotEnoughSeats, _statuses.Saved[c.RequestId].Reason);
        var cached = JsonSerializer.Deserialize<ShowCache.CacheEntry>(_cache.Data[ShowCache.Key(1)].Value, Make.Json);
        Assert.Equal(2, cached!.Data!.AvailableSeats); // write-through: Redis already shows the new count
    }

    [Fact]
    public async Task Redelivered_message_is_not_applied_twice()
    {
        var a = Make.Request("a", seats: 2);
        await _sut.ProcessAsync([Deliver(a)], default);
        await _sut.ProcessAsync([Deliver(a)], default); // RabbitMQ redelivery after a crash
        Assert.Equal(8, _repo.Shows[1].AvailableSeats);
    }

    [Fact]
    public async Task Invalid_messages_go_straight_to_the_dead_letter_queue()
    {
        var garbage = new IncomingDelivery(++_tag, Encoding.UTF8.GetBytes("not json"), 0, null);
        var invalid = Deliver(Make.Request(seats: 99));
        var result = await _sut.ProcessAsync([garbage, invalid], default);
        Assert.Equal(2, result.DeadLetter.Count);
        Assert.Equal(0, _repo.Calls);
    }

    [Fact]
    public async Task Failed_batch_is_split_so_good_messages_still_succeed()
    {
        _repo.FailBatches = true;
        var good = Make.Request("good", seats: 1);
        var poison = Make.Request("poison", seats: 1);
        _repo.AlwaysFail.Add(poison.RequestId);

        var result = await _sut.ProcessAsync([Deliver(good), Deliver(poison)], default);

        Assert.Equal(ReservationState.Confirmed, _statuses.Saved[good.RequestId].State);
        var retry = Assert.Single(result.Retry);
        Assert.Equal(1, retry.NextRetryCount);
    }

    [Fact]
    public async Task Poison_message_is_dead_lettered_after_max_retries_not_looped_forever()
    {
        var poison = Make.Request("poison", seats: 1);
        _repo.AlwaysFail.Add(poison.RequestId);
        var result = await _sut.ProcessAsync([Deliver(poison, retry: 3)], default);
        Assert.Empty(result.Retry);
        Assert.Single(result.DeadLetter);
        Assert.Equal(ReservationState.Failed, _statuses.Saved[poison.RequestId].State);
    }

    [Fact]
    public async Task Redis_outage_does_not_fail_a_committed_batch()
    {
        _statuses.Down = true;
        _cache.Down = true;
        var result = await _sut.ProcessAsync([Deliver(Make.Request(seats: 1))], default);
        Assert.Single(result.Completed);
        Assert.Empty(result.Retry);
        Assert.Equal(9, _repo.Shows[1].AvailableSeats);
    }
}

public class IngestionBufferTests
{
    private sealed class RecordingPublisher : IBatchPublisher
    {
        public List<int> BatchSizes { get; } = [];

        public Exception? Fail { get; set; }

        public void PublishBatch(IReadOnlyList<ReservationMessage> messages)
        {
            Thread.Sleep(20);
            if (Fail is not null)
                throw Fail;
            lock (BatchSizes)
                BatchSizes.Add(messages.Count);
        }
    }

    private sealed class Shedder : ILoadShedder
    {
        public bool ShouldShed { get; set; }
    }

    private static IngestionBuffer Create(IBatchPublisher publisher, ILoadShedder shedder, int capacity = 10_000) =>
        new(publisher, shedder, MsOptions.Create(new IngestionOptions { BufferCapacity = capacity, PublishBatchSize = 500, AcceptTimeoutSeconds = 5 }), NullLogger<IngestionBuffer>.Instance);

    [Fact]
    public async Task Many_concurrent_requests_share_few_broker_round_trips()
    {
        var publisher = new RecordingPublisher();
        using var sut = Create(publisher, new Shedder());
        await sut.StartAsync(default);

        var results = await Task.WhenAll(Enumerable.Range(0, 2_000).Select(_ => sut.EnqueueAsync(Make.Request(), default)));

        Assert.True(results.All(r => r == IngestResult.Accepted));
        Assert.Equal(2_000, publisher.BatchSizes.Sum());
        Assert.True(publisher.BatchSizes.Count < 100, $"{publisher.BatchSizes.Count} round-trips");
        await sut.StopAsync(default);
    }

    [Fact]
    public async Task Load_shedding_and_full_buffer_answer_overloaded_immediately()
    {
        var shedder = new Shedder { ShouldShed = true };
        using var sut = Create(new RecordingPublisher(), shedder, capacity: 100);
        Assert.Equal(IngestResult.Overloaded, await sut.EnqueueAsync(Make.Request(), default));

        shedder.ShouldShed = false; // not started: nothing drains the buffer
        var results = Enumerable.Range(0, 150).Select(_ => sut.EnqueueAsync(Make.Request(), default)).ToList();
        await Task.Delay(50);
        Assert.Equal(50, results.Count(t => t.IsCompleted && t.Result == IngestResult.Overloaded));
    }

    [Fact]
    public async Task Broker_failures_are_reported_honestly()
    {
        var publisher = new RecordingPublisher { Fail = new PublishFailedException("nack") };
        using var sut = Create(publisher, new Shedder());
        await sut.StartAsync(default);
        Assert.Equal(IngestResult.Failed, await sut.EnqueueAsync(Make.Request(), default));

        publisher.Fail = new PublishFailedException("timeout", maybeStored: true);
        await Task.Delay(300);
        Assert.Equal(IngestResult.Unknown, await sut.EnqueueAsync(Make.Request(), default));
        await sut.StopAsync(default);
    }
}
