using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitSend.Classes;


var factory = new ConnectionFactory { HostName = "localhost" };
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

await channel.QueueDeclareAsync(queue: "report_queue", durable: false, exclusive: false, autoDelete: false, arguments: null);

var types = new[] { "Purchase", "Sales", "Inventory", "Revenue" };
var random = new Random();
for(int i = 0; i < 100; i++)
{
    var report = new ReportRequest
    {
        ReportId = $"RPT - {i}",
        ReportType = types[random.Next(types.Length)],
        RequestedAt = DateTime.Now
    };
    var json = JsonSerializer.Serialize(report);
    var body = Encoding.UTF8.GetBytes(json);
    var properties = new BasicProperties
    {
        Persistent = true
    };
    await channel.BasicPublishAsync(exchange: string.Empty, routingKey: "report_queue", mandatory: true, basicProperties: properties, body: body);
    Console.WriteLine($"Sent {report.ReportType} Report ({report.ReportId})");

}

Console.ReadLine();
await channel.CloseAsync();
await connection.CloseAsync();
