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
    // Reconnect on its own, but do not recreate topology: the producer owns that.
    AutomaticRecoveryEnabled = true,
    TopologyRecoveryEnabled = true
};
// Passing the endpoints rather than relying on factory.Uri alone is what lets a
// node stop without taking this consumer with it: the client tries the others,
// both on the first connection and on every recovery attempt.
var endpoints = amqpUrls.Select(url => new AmqpTcpEndpoint(new Uri(url))).ToList();

await using var connection = await ConnectAsync(factory, endpoints, logger, stopping.Token);
await using var channel = await connection.CreateChannelAsync(cancellationToken: stopping.Token);

// A consumer with no prefetch limit is handed the whole queue, which starves its
// peers and holds every one of those messages in this process's memory.
await channel.BasicQosAsync(0, prefetch, false, stopping.Token);

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (_, delivered) =>
{
    // Everything below runs inside an async event handler, and an exception thrown
    // out of one is not merely unlogged: the client stops dispatching to this
    // consumer, which then sits holding a full prefetch window while the broker
    // still reports it as active. Observed after a broker outage -- three replicas
    // stuck with twenty unacknowledged messages each, a queue that would not drain,
    // and not one line in any log. Catching here is what turns that into a message.
    try
    {
        await Handle(delivered);
    }
    catch (Exception e)
    {
        Log.DeliveryFailed(logger, delivered.DeliveryTag, e.ToString());
    }
};

async Task Handle(BasicDeliverEventArgs delivered)
{
    var messageId = delivered.BasicProperties.MessageId ?? delivered.DeliveryTag.ToString();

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
        await channel.BasicRejectAsync(delivered.DeliveryTag, false, stopping.Token);
        return;
    }

    if (order is null || string.IsNullOrEmpty(order.OrderId))
    {
        Log.OrderRejected(logger, messageId, "it carries no order id");
        await channel.BasicRejectAsync(delivered.DeliveryTag, false, stopping.Token);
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

    await channel.BasicAckAsync(delivered.DeliveryTag, false, stopping.Token);
}

await channel.BasicConsumeAsync(ConsumerName, autoAck: false, consumer, stopping.Token);
Log.Consuming(logger, ConsumerName, instance, prefetch);

try
{
    await Task.Delay(Timeout.Infinite, stopping.Token);
}
catch (OperationCanceledException)
{
    Log.ShuttingDown(logger);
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
