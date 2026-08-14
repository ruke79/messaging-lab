// SPDX-License-Identifier: Apache-2.0

using System.Diagnostics;
using System.Text;
using OpenTelemetry;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using RabbitMQ.Client.Events;

namespace Notify;

// Tracing for a consumer whose client does not instrument itself.
//
// The Java agent in the accounting image traces its RabbitMQ client without being
// asked; the .NET client is not instrumented that way, so the span and the context
// extraction are written out here. That asymmetry is the reason this file exists.
internal static class Telemetry
{
    private static readonly ActivitySource Source = new("Notify");

    // An ActivitySource with no listener does nothing, so with tracing off every call
    // below returns null and costs an allocation-free branch.
    public static TracerProvider? Start(string serviceName)
    {
        if (Environment.GetEnvironmentVariable("OTEL_TRACES_EXPORTER") != "otlp")
        {
            return null;
        }

        return Sdk.CreateTracerProviderBuilder()
            .SetResourceBuilder(ResourceBuilder.CreateDefault().AddService(
                Environment.GetEnvironmentVariable("OTEL_SERVICE_NAME") ?? serviceName))
            .AddSource(Source.Name)
            .AddOtlpExporter()
            .Build();
    }

    public static Activity? StartConsume(BasicDeliverEventArgs delivered, string messageId)
    {
        var parent = ExtractContext(delivered);

        var activity = Source.StartActivity(
            $"consume {delivered.RoutingKey}", ActivityKind.Consumer, parent);

        activity?.SetTag("messaging.system", "rabbitmq");
        activity?.SetTag("messaging.operation.type", "process");
        activity?.SetTag("messaging.destination.name", "notify");
        activity?.SetTag("messaging.rabbitmq.destination.routing_key", delivered.RoutingKey);
        activity?.SetTag("messaging.message.id", messageId);
        return activity;
    }

    // W3C trace context out of the AMQP headers. TryParse with isRemote: true is what
    // marks the parent as belonging to another process, which is what makes the two
    // spans one trace rather than one span with a borrowed id.
    private static ActivityContext ExtractContext(BasicDeliverEventArgs delivered)
    {
        var headers = delivered.BasicProperties.Headers;
        if (headers is null)
        {
            return default;
        }

        return ActivityContext.TryParse(Header(headers, "traceparent"), Header(headers, "tracestate"),
            isRemote: true, out var context)
            ? context
            : default;
    }

    private static string? Header(IDictionary<string, object?> headers, string key) =>
        headers.TryGetValue(key, out var value) && value is byte[] bytes
            ? Encoding.UTF8.GetString(bytes)
            : null;
}
