// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Microsoft.Extensions.Logging;
using Notify;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

const string ConsumerName = "notify";
// Which replica this is, so a scaled group can be told apart in the logs.
var instance = Environment.GetEnvironmentVariable("HOSTNAME") ?? "single";

using var loggerFactory = LoggerFactory.Create(builder => builder.AddSimpleConsole(options =>
{
    options.SingleLine = true;
    options.TimestampFormat = "yyyy-MM-dd HH:mm:ss ";
}));
var logger = loggerFactory.CreateLogger(ConsumerName);

// Tracing, when the environment asks for it. Nothing here is conditional afterwards:
// an ActivitySource with no listener is a no-op, so the code below reads the same
// whether or not the tracing overlay is in use.
var tracing = Telemetry.Start(ConsumerName);

var amqpUrl = Environment.GetEnvironmentVariable("RABBITMQ_URL")
    ?? throw new InvalidOperationException("RABBITMQ_URL is not set.");
var prefetch = ushort.TryParse(Environment.GetEnvironmentVariable("PREFETCH_COUNT"), out var configured)
    ? configured
    : (ushort)20;
// A consumer that finishes instantly leaves nothing in the queue, and prefetch and
// priority are only visible when there is a backlog to spread out or to reorder.
var processingDelay = int.TryParse(Environment.GetEnvironmentVariable("PROCESSING_DELAY_MS"), out var delay)
    ? delay
    : 0;

using var stopping = new CancellationTokenSource();
Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    stopping.Cancel();
};
AppDomain.CurrentDomain.ProcessExit += (_, _) => stopping.Cancel();

// The producer emits camelCase JSON; the General default would match nothing.
var json = new JsonSerializerOptions(JsonSerializerDefaults.Web);

// One url, or a comma separated cluster. The first entry carries the credentials
// and the vhost; the others only have to name a node.
var amqpUrls = amqpUrl.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
var factory = new ConnectionFactory
{
    Uri = new Uri(amqpUrls[0]),
    ClientProvidedName = ConsumerName,
    // Off on purpose; see the loop below. The topology belongs to the producer either
    // way, so there would be nothing for topology recovery to rebuild.
    AutomaticRecoveryEnabled = false,
    TopologyRecoveryEnabled = false
};
// Passing the endpoints rather than relying on factory.Uri alone is what lets a node
// stop without taking this consumer with it: the client tries the others, on the first
// connection and on every reconnect.
var endpoints = amqpUrls.Select(url => new AmqpTcpEndpoint(new Uri(url))).ToList();

// Automatic recovery is deliberately off, and this is the reason.
//
// With it on, the client reconnects and re-registers the consumer by itself, which
// looks like exactly what is wanted until a delivery outlives the connection it
// arrived on. Its delivery tag belongs to a channel that no longer exists, so
// acknowledging it either throws AlreadyClosedException or -- worse -- is discarded
// silently as a tag from before the recovery. Measured against a three node cluster
// losing quorum: the consumer went on handling messages after the recovery, none of
// those acknowledgements took effect, the broker went on holding twenty deliveries as
// outstanding, and delivery stopped for good. Three replicas, no error in any log, a
// queue that would not drain, and a broker still reporting every consumer as active.
//
// Owning the reconnect instead makes each connection a generation with its own
// channel and its own consumer. A delivery can then never span one: whatever was in
// flight dies with its channel, the broker requeues it, and the next generation gets
// it again with tags that belong to the channel doing the acknowledging. It is also
// what the Go publisher in this project already does, for the same reason.
while (!stopping.IsCancellationRequested)
{
    try
    {
        await RunGenerationAsync();
    }
    catch (OperationCanceledException) when (stopping.IsCancellationRequested)
    {
        break;
    }
    catch (Exception e)
    {
        Log.GenerationFailed(logger, e.Message);
        await Task.Delay(TimeSpan.FromSeconds(1), stopping.Token);
    }
}

Log.ShuttingDown(logger);
tracing?.Dispose();

// Consumes until the connection or the channel goes away, then returns so the caller
// can start again from a clean one.
async Task RunGenerationAsync()
{
    await using var connection = await ConnectAsync(factory, endpoints, logger, stopping.Token);
    await using var channel = await connection.CreateChannelAsync(cancellationToken: stopping.Token);

    // Closure is the signal to rebuild, so it has to be observable rather than
    // silent. TrySetResult, because the connection and the channel both report it.
    var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    connection.ConnectionShutdownAsync += (_, e) =>
    {
        Log.ConnectionLost(logger, e.ReplyCode, e.ReplyText ?? "");
        closed.TrySetResult();
        return Task.CompletedTask;
    };
    channel.ChannelShutdownAsync += (_, e) =>
    {
        Log.ChannelClosed(logger, e.ReplyCode, e.ReplyText ?? "");
        closed.TrySetResult();
        return Task.CompletedTask;
    };

    // A consumer with no prefetch limit is handed the whole queue, which starves its
    // peers and holds every one of those messages in this process's memory.
    await channel.BasicQosAsync(0, prefetch, false, stopping.Token);

    var consumer = new AsyncEventingBasicConsumer(channel);
    consumer.ReceivedAsync += async (_, delivered) =>
    {
        // An exception thrown out of an async event handler is not merely unlogged:
        // the client stops dispatching to this consumer, which then sits holding a
        // full prefetch window while the broker still reports it as active.
        try
        {
            await HandleAsync(channel, delivered);
        }
        catch (Exception e)
        {
            Log.DeliveryFailed(logger, delivered.DeliveryTag, e.ToString());
        }
    };

    await channel.BasicConsumeAsync(ConsumerName, autoAck: false, consumer, stopping.Token);
    Log.Consuming(logger, ConsumerName, instance, prefetch);

    await closed.Task.WaitAsync(stopping.Token);
    Log.Reconnecting(logger);
}

// The channel is passed in rather than captured, so an acknowledgement always goes to
// the channel the delivery arrived on and never to a later generation's.
async Task HandleAsync(IChannel channel, BasicDeliverEventArgs delivered)
{
    var messageId = delivered.BasicProperties.MessageId ?? delivered.DeliveryTag.ToString();

    // The producer wrote the trace context into the headers, which is the only part of
    // a message the broker carries for free. Without this the consumer starts a trace
    // of its own and the order looks like two unrelated events.
    using var activity = Telemetry.StartConsume(delivered, messageId);

    Order? order;
    try
    {
        order = JsonSerializer.Deserialize<Order>(delivered.Body.Span, json);
    }
    catch (JsonException e)
    {
        // Retrying will not make this parse. Rejecting without requeue hands it to
        // the queue's dead letter exchange instead of putting it back at the head.
        Log.OrderRejected(logger, messageId, e.Message);
        await SettleAsync(channel, () => channel.BasicRejectAsync(delivered.DeliveryTag, false, stopping.Token));
        return;
    }

    if (order is null || string.IsNullOrEmpty(order.OrderId))
    {
        Log.OrderRejected(logger, messageId, "it carries no order id");
        await SettleAsync(channel, () => channel.BasicRejectAsync(delivered.DeliveryTag, false, stopping.Token));
        return;
    }

    // This consumer has no retry ladder on purpose: sending a notification twice is
    // cheaper than building one, and the routing key already tells it whether the
    // order is worth escalating.
    var channelName = delivered.RoutingKey.EndsWith(".high_value", StringComparison.Ordinal)
        ? "phone call"
        : "email";
    if (processingDelay > 0)
    {
        await Task.Delay(processingDelay, stopping.Token);
    }

    Log.OrderNotified(logger, instance, order.CustomerId, order.OrderId, channelName);
    await SettleAsync(channel, () => channel.BasicAckAsync(delivered.DeliveryTag, false, stopping.Token));
}

// Settling a delivery on a channel that has already closed cannot succeed, and does
// not need to: the broker requeues everything that was outstanding on it. Skipping is
// the correct outcome, and saying so is what keeps it from looking like a lost message.
async Task SettleAsync(IChannel channel, Func<ValueTask> settle)
{
    if (!channel.IsOpen)
    {
        Log.SettleSkipped(logger);
        return;
    }

    await settle();
}

static async Task<IConnection> ConnectAsync(
    ConnectionFactory factory,
    IList<AmqpTcpEndpoint> endpoints,
    ILogger logger,
    CancellationToken token)
{
    for (var attempt = 1; attempt <= 30; attempt++)
    {
        try
        {
            return await factory.CreateConnectionAsync(endpoints, token);
        }
        catch (Exception e) when (attempt < 30)
        {
            Log.BrokerUnreachable(logger, e.Message);
            await Task.Delay(TimeSpan.FromSeconds(1), token);
        }
    }

    throw new InvalidOperationException("RabbitMQ was not reachable after 30 attempts.");
}

internal sealed record Order(
    string OrderId,
    string CustomerId,
    long AmountUnits,
    string Currency,
    string State);
