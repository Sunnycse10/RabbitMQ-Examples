using System.Reflection.Metadata.Ecma335;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using rabbitReceive;

var factory = new ConnectionFactory { HostName = "localhost" };
var connection = await factory.CreateConnectionAsync();
var channel = await connection.CreateChannelAsync();

string exchangeName = "logs";
await channel.ExchangeDeclareAsync(exchange: exchangeName, type: ExchangeType.Fanout);

string queueName = "logs_console";
await channel.QueueDeclareAsync(queue: queueName, durable: false, exclusive: false, autoDelete: false, arguments: null);
await channel.QueueBindAsync(queue: queueName, exchange: exchangeName, routingKey: string.Empty);
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += (sender, args) =>
{
    byte[] body = args.Body.ToArray();
    var message = Encoding.UTF8.GetString(body);
    Console.WriteLine(message);
    return Task.CompletedTask;
};

await channel.BasicConsumeAsync(queue:queueName, autoAck: true, consumer: consumer);
Console.ReadLine();
await channel.CloseAsync();
await connection.CloseAsync();
