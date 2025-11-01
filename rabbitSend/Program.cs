using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitSend.Classes;


var factory = new ConnectionFactory { HostName = "localhost" };
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

string exchangeName = "logs_direct";

await channel.ExchangeDeclareAsync(exchange: exchangeName , type: ExchangeType.Direct);

//await channel.QueueDeclareAsync(queue: "report_queue", durable: false, exclusive: false, autoDelete: false, arguments: null);

for(int i = 0; i < 10; i++)
{
    string s = Console.ReadLine();
    Severity sev = (Severity)new Random().Next(Enum.GetValues(typeof(Severity)).Length);
    s = $"[{sev}]-{s}";
    var json = JsonSerializer.Serialize(s);
    var body = Encoding.UTF8.GetBytes(json);   
    await channel.BasicPublishAsync(exchange: exchangeName, routingKey: sev.ToString(),  body: body);
    Console.WriteLine($"Sent {s}");

}

Console.ReadLine();
await channel.CloseAsync();
await connection.CloseAsync();
