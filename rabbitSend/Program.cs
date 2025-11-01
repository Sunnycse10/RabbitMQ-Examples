using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitSend.Classes;


var factory = new ConnectionFactory { HostName = "localhost" };
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

string exchangeName = "logs_topic";

await channel.ExchangeDeclareAsync(exchange: exchangeName , type: ExchangeType.Topic);

//await channel.QueueDeclareAsync(queue: "report_queue", durable: false, exclusive: false, autoDelete: false, arguments: null);
Dictionary<string,object> topics = new Dictionary<string, object> {
    { "order.orderlines", new[] { "item 1", "item 2" }},
    {"order.orderId", 2},
    {"order.orderlines.count", 2},
    {"order.status","pending" },
    {"user.userid",100 },
    {"user.name","John Wick"},
    {"user.address.country","Finland"},
    {"user.address", "Turku 20540"}
    };

for (int i = 0; i < 30; i++)
{
    string[] routingKeys = topics.Keys.ToArray();
    string routingKey = routingKeys[new Random().Next(routingKeys.Length)];
    object data = topics[routingKey];
    var json = JsonSerializer.Serialize(data);
    var body = Encoding.UTF8.GetBytes(json);
    await channel.BasicPublishAsync(exchange: exchangeName, routingKey: routingKey, body: body);
    Console.WriteLine($"Sent {routingKey} : {data}");
}

Console.ReadLine();
await channel.CloseAsync();
await connection.CloseAsync();
