// SPDX-License-Identifier: Apache-2.0

using Microsoft.Extensions.Logging;

namespace Notify;

// Source generated so the arguments are only evaluated when the level is enabled,
// which the Release analyzer settings insist on.
internal static partial class Log
{
    [LoggerMessage(
        Level = LogLevel.Information,
        EventName = "notify.consuming",
        Message = "Consuming {queue} as {instance} with prefetch {prefetch}")]
    public static partial void Consuming(ILogger logger, string queue, string instance, ushort prefetch);

    [LoggerMessage(
        Level = LogLevel.Information,
        EventName = "notify.order.notified",
        Message = "{instance} notifying customer {customerId} about order {orderId} by {channel}")]
    public static partial void OrderNotified(ILogger logger, string instance, string customerId, string orderId, string channel);

    [LoggerMessage(
        Level = LogLevel.Warning,
        EventName = "notify.connection.lost",
        Message = "The connection closed: {replyCode} {replyText}")]
    public static partial void ConnectionLost(ILogger logger, ushort replyCode, string replyText);

    [LoggerMessage(
        Level = LogLevel.Information,
        EventName = "notify.reconnecting",
        Message = "Rebuilding the connection, channel and consumer")]
    public static partial void Reconnecting(ILogger logger);

    [LoggerMessage(
        Level = LogLevel.Error,
        EventName = "notify.generation.failed",
        Message = "This connection generation ended badly, starting another: {error}")]
    public static partial void GenerationFailed(ILogger logger, string error);

    [LoggerMessage(
        Level = LogLevel.Warning,
        EventName = "notify.settle.skipped",
        Message = "The channel closed before this delivery could be settled; the broker will requeue it")]
    public static partial void SettleSkipped(ILogger logger);

    [LoggerMessage(
        Level = LogLevel.Warning,
        EventName = "notify.channel.closed",
        Message = "The channel closed: {replyCode} {replyText}")]
    public static partial void ChannelClosed(ILogger logger, ushort replyCode, string replyText);

    [LoggerMessage(
        Level = LogLevel.Error,
        EventName = "notify.delivery.failed",
        Message = "Delivery {deliveryTag} threw, which would otherwise stop this consumer silently: {error}")]
    public static partial void DeliveryFailed(ILogger logger, ulong deliveryTag, string error);

    [LoggerMessage(
        Level = LogLevel.Error,
        EventName = "notify.order.rejected",
        Message = "Rejecting {messageId} to the dead letter exchange: {reason}")]
    public static partial void OrderRejected(ILogger logger, string messageId, string reason);

    [LoggerMessage(
        Level = LogLevel.Warning,
        EventName = "notify.broker.unreachable",
        Message = "RabbitMQ is not reachable yet ({reason}), retrying")]
    public static partial void BrokerUnreachable(ILogger logger, string reason);

    [LoggerMessage(
        Level = LogLevel.Information,
        EventName = "notify.shutdown",
        Message = "Shutdown requested, stopping the consumer")]
    public static partial void ShuttingDown(ILogger logger);
}
