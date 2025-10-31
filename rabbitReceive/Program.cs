using System.Reflection.Metadata.Ecma335;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using rabbitReceive;

var factory = new ConnectionFactory { HostName = "localhost" };
var connection = await factory.CreateConnectionAsync();
var channel = await connection.CreateChannelAsync();

await channel.QueueDeclareAsync(queue: "report_queue", durable: false, exclusive: false, autoDelete: false, arguments: null);
await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (sender, args) =>
{
    var body = args.Body.ToArray();

    var message = Encoding.UTF8.GetString(body);
    var report = JsonSerializer.Deserialize<ReportRequest>(message);
    Console.WriteLine($"Generating {report.ReportType} with report Id {report.ReportId}");
    var fileName = $"{report.ReportId}_{report.ReportType}.txt";
    await File.WriteAllTextAsync(fileName, $"{report.ReportId}\nType {report.ReportType}\nGenerated at{DateTime.Now}");
    Console.WriteLine($"Completed {report.ReportType} report ({report.ReportId})");
    await channel.BasicAckAsync(deliveryTag: args.DeliveryTag, multiple: false);
};

await channel.BasicConsumeAsync("report_queue", autoAck: false, consumer: consumer);
Console.ReadLine();
await channel.CloseAsync();
await connection.CloseAsync();
